import os
import uuid
import pandas as pd
from dagster import asset, get_dagster_logger
from sqlalchemy import text
from nordhem_pipelines.resources import PostgresResource

SYNTHEA_CSV_PATH = os.getenv("SYNTHEA_CSV_PATH", "./synthea/output/csv")


def _csv(filename: str) -> pd.DataFrame:
    return pd.read_csv(os.path.join(SYNTHEA_CSV_PATH, filename), low_memory=False)


def _first_tenant_id(conn) -> str:
    row = conn.execute(text(
        "SELECT tenant_id FROM operational.tenants ORDER BY created_at LIMIT 1"
    )).fetchone()
    if not row:
        raise RuntimeError("No tenants found — run generate_synthetic_employers first")
    return str(row.tenant_id)


@asset(deps=["generate_synthetic_employers"])
def ingest_synthea(postgres: PostgresResource) -> None:
    """Loads Synthea CSV output into nordhem_source. All inserts use ON CONFLICT DO NOTHING — idempotent."""
    log = get_dagster_logger()
    engine = postgres.get_engine()

    with engine.begin() as conn:
        tenant_id = _first_tenant_id(conn)
        tenant_rows = conn.execute(text(
            "SELECT tenant_id FROM operational.tenants"
        )).fetchall()
        tenant_ids = [str(r.tenant_id) for r in tenant_rows]

        # ── reference.diagnoses ───────────────────────────────────────────────
        conditions = _csv("conditions.csv")[["CODE", "DESCRIPTION"]].drop_duplicates("CODE")
        for _, row in conditions.iterrows():
            conn.execute(text("""
                INSERT INTO reference.diagnoses (diagnosis_code, description)
                VALUES (:code, :description)
                ON CONFLICT (diagnosis_code) DO NOTHING
            """), {"code": str(row["CODE"])[:20], "description": str(row["DESCRIPTION"])[:500]})
        log.info(f"Upserted {len(conditions)} diagnoses")

        # ── reference.procedure_codes ─────────────────────────────────────────
        # Load from both procedures.csv and claims_transactions.csv to ensure all codes are present
        procedures = _csv("procedures.csv")[["CODE", "DESCRIPTION"]].drop_duplicates("CODE")
        for _, row in procedures.iterrows():
            conn.execute(text("""
                INSERT INTO reference.procedure_codes (procedure_code, description)
                VALUES (:code, :description)
                ON CONFLICT (procedure_code) DO NOTHING
            """), {"code": str(row["CODE"])[:20], "description": str(row["DESCRIPTION"])[:500]})

        claim_tx_codes = (
            _csv("claims_transactions.csv")[["PROCEDURECODE"]]
            .dropna()
            .drop_duplicates()
        )
        for _, row in claim_tx_codes.iterrows():
            code = str(row["PROCEDURECODE"]).strip()[:20]
            if code:
                conn.execute(text("""
                    INSERT INTO reference.procedure_codes (procedure_code, description)
                    VALUES (:code, 'Synthea procedure')
                    ON CONFLICT (procedure_code) DO NOTHING
                """), {"code": code})
        log.info(f"Upserted {len(procedures) + len(claim_tx_codes)} procedure codes")

        # ── reference.providers ───────────────────────────────────────────────
        orgs = _csv("organizations.csv")[["Id", "NAME", "ADDRESS", "CITY", "STATE", "ZIP", "PHONE"]].copy()
        orgs.columns = ["npi", "name", "address", "city", "state", "zip", "phone"]
        for _, row in orgs.iterrows():
            conn.execute(text("""
                INSERT INTO reference.providers (provider_npi, provider_name, provider_type, address_line_1, city, state, zip_code, phone)
                VALUES (:npi, :name, 'Organization', :address, :city, :state, :zip, :phone)
                ON CONFLICT (provider_npi) DO NOTHING
            """), {"npi": str(row["npi"])[:20], "name": str(row["name"])[:255],
                   "address": str(row["address"])[:255], "city": str(row["city"])[:100],
                   "state": str(row["state"])[:50], "zip": str(row["zip"])[:20],
                   "phone": str(row["phone"])[:20]})
        log.info(f"Upserted {len(orgs)} provider organisations")

        # ── operational.plans (from payers) ───────────────────────────────────
        payers = _csv("payers.csv")[["Id", "NAME"]].drop_duplicates("Id")
        for i, (_, row) in enumerate(payers.iterrows()):
            tid = tenant_ids[i % len(tenant_ids)]
            conn.execute(text("""
                INSERT INTO operational.plans (tenant_id, plan_code, plan_name, effective_date)
                VALUES (:tenant_id, :plan_code, :plan_name, '2020-01-01')
                ON CONFLICT DO NOTHING
            """), {"tenant_id": tid, "plan_code": str(row["Id"])[:100], "plan_name": str(row["NAME"])[:255]})
        log.info(f"Upserted {len(payers)} plans")

        payer_to_plan = {}
        plan_rows = conn.execute(text(
            "SELECT plan_id, plan_code FROM operational.plans"
        )).fetchall()
        payer_to_plan = {r.plan_code: str(r.plan_id) for r in plan_rows}

        plan_to_tenant = {}
        plan_rows2 = conn.execute(text(
            "SELECT plan_id, tenant_id FROM operational.plans"
        )).fetchall()
        plan_to_tenant = {str(r.plan_id): str(r.tenant_id) for r in plan_rows2}

        # ── operational.members + member_contact ──────────────────────────────
        patients = _csv("patients.csv")
        patient_to_member = {}
        for i, (_, row) in enumerate(patients.iterrows()):
            tid = tenant_ids[i % len(tenant_ids)]

            employer_row = conn.execute(text(
                "SELECT employer_id FROM operational.employers WHERE tenant_id = :tid LIMIT 1"
            ), {"tid": tid}).fetchone()
            if not employer_row:
                continue
            employer_id = str(employer_row.employer_id)

            result = conn.execute(text("""
                INSERT INTO operational.members
                    (tenant_id, employer_id, external_id, first_name, last_name, date_of_birth, gender)
                VALUES (:tenant_id, :employer_id, :external_id, :first_name, :last_name, :dob, :gender)
                ON CONFLICT DO NOTHING
                RETURNING member_id
            """), {
                "tenant_id": tid,
                "employer_id": employer_id,
                "external_id": str(row["Id"])[:100],
                "first_name": str(row["FIRST"])[:100],
                "last_name": str(row["LAST"])[:100],
                "dob": str(row["BIRTHDATE"])[:10],
                "gender": str(row["GENDER"])[:20],
            })
            returned = result.fetchone()
            if returned:
                member_id = str(returned.member_id)
            else:
                existing = conn.execute(text(
                    "SELECT member_id FROM operational.members WHERE tenant_id = :tid AND external_id = :ext"
                ), {"tid": tid, "ext": str(row["Id"])[:100]}).fetchone()
                member_id = str(existing.member_id) if existing else None

            if member_id:
                patient_to_member[str(row["Id"])] = (member_id, tid)
                conn.execute(text("""
                    INSERT INTO operational.member_contact
                        (tenant_id, member_id, address_line_1, city, state, zip_code, latitude, longitude)
                    VALUES (:tenant_id, :member_id, :address, :city, :state, :zip, :lat, :lon)
                    ON CONFLICT DO NOTHING
                """), {
                    "tenant_id": tid, "member_id": member_id,
                    "address": str(row.get("ADDRESS", ""))[:255],
                    "city": str(row.get("CITY", ""))[:100],
                    "state": str(row.get("STATE", ""))[:50],
                    "zip": str(row.get("ZIP", ""))[:20],
                    "lat": row.get("LAT") if pd.notna(row.get("LAT")) else None,
                    "lon": row.get("LON") if pd.notna(row.get("LON")) else None,
                })
        log.info(f"Upserted {len(patient_to_member)} members")

        # ── operational.enrollments (from payer_transitions) ──────────────────
        transitions = _csv("payer_transitions.csv")
        enroll_count = 0
        for _, row in transitions.iterrows():
            patient_id = str(row["PATIENT"])
            if patient_id not in patient_to_member:
                continue
            member_id, tid = patient_to_member[patient_id]
            plan_code = str(row["PAYER"])
            plan_id = payer_to_plan.get(plan_code)
            if not plan_id:
                continue

            policy_row = conn.execute(text(
                "SELECT policy_id FROM operational.policies WHERE tenant_id = :tid AND plan_id = :plan_id LIMIT 1"
            ), {"tid": tid, "plan_id": plan_id}).fetchone()

            if not policy_row:
                employer_row = conn.execute(text(
                    "SELECT employer_id FROM operational.employers WHERE tenant_id = :tid LIMIT 1"
                ), {"tid": tid}).fetchone()
                if not employer_row:
                    continue
                pol_result = conn.execute(text("""
                    INSERT INTO operational.policies (tenant_id, employer_id, plan_id, effective_date)
                    VALUES (:tid, :employer_id, :plan_id, :effective_date)
                    ON CONFLICT DO NOTHING
                    RETURNING policy_id
                """), {"tid": tid, "employer_id": str(employer_row.employer_id),
                       "plan_id": plan_id, "effective_date": str(row["START_DATE"])[:10]})
                pol_returned = pol_result.fetchone()
                policy_id = str(pol_returned.policy_id) if pol_returned else None
            else:
                policy_id = str(policy_row.policy_id)

            if not policy_id:
                continue

            end_date = str(row["END_DATE"])[:10] if pd.notna(row.get("END_DATE")) and str(row.get("END_DATE", "")) not in ("", "nan") else None
            conn.execute(text("""
                INSERT INTO operational.enrollments
                    (tenant_id, member_id, plan_id, policy_id, enrollment_date, termination_date, enrollment_status)
                VALUES (:tid, :member_id, :plan_id, :policy_id, :start, :end, 'active')
                ON CONFLICT DO NOTHING
            """), {"tid": tid, "member_id": member_id, "plan_id": plan_id,
                   "policy_id": policy_id, "start": str(row["START_DATE"])[:10], "end": end_date})
            enroll_count += 1
        log.info(f"Upserted {enroll_count} enrollments")

        # ── operational.claims ────────────────────────────────────────────────
        claims = _csv("claims.csv")
        claim_map = {}
        claim_count = 0
        for _, row in claims.iterrows():
            patient_id = str(row["PATIENTID"])
            if patient_id not in patient_to_member:
                continue
            member_id, tid = patient_to_member[patient_id]
            plan_code = str(row.get("PRIMARYPATIENTINSURANCEID", ""))
            plan_id = payer_to_plan.get(plan_code)

            service_date = str(row.get("SERVICEDATE", "2020-01-01"))[:10]

            result = conn.execute(text("""
                INSERT INTO operational.claims
                    (tenant_id, member_id, plan_id, external_claim_id, service_date, claim_status)
                VALUES (:tid, :member_id, :plan_id, :ext_id, :service_date, 'adjudicated')
                ON CONFLICT DO NOTHING
                RETURNING claim_id
            """), {
                "tid": tid, "member_id": member_id, "plan_id": plan_id,
                "ext_id": str(row["Id"])[:100],
                "service_date": service_date,
            })
            returned = result.fetchone()
            if returned:
                claim_map[str(row["Id"])] = (str(returned.claim_id), tid)
                claim_count += 1
        log.info(f"Upserted {claim_count} claims")

        # ── operational.claim_lines (from claims_transactions) ────────────────
        transactions = _csv("claims_transactions.csv")
        line_count = 0
        for _, row in transactions.iterrows():
            claim_id_ext = str(row.get("CLAIMID", ""))
            if claim_id_ext not in claim_map:
                continue
            claim_id, tid = claim_map[claim_id_ext]
            procedure_code = str(row.get("PROCEDURECODE", ""))[:20] or None
            service_date = str(row.get("FROMDATE", "2020-01-01"))[:10]
            conn.execute(text("""
                INSERT INTO operational.claim_lines
                    (tenant_id, claim_id, line_number, service_date, procedure_code,
                     charge_amount, allowed_amount, paid_amount, line_status)
                VALUES (:tid, :claim_id, :line_num, :service_date, :procedure_code,
                        :charge, :allowed, :paid, 'adjudicated')
                ON CONFLICT DO NOTHING
            """), {
                "tid": tid, "claim_id": claim_id,
                "line_num": int(row["LINENOTE"]) if pd.notna(row.get("LINENOTE")) else 1,
                "service_date": service_date,
                "procedure_code": procedure_code,
                "charge": float(row["AMOUNT"]) if pd.notna(row.get("AMOUNT")) else None,
                "allowed": float(row["UNITAMOUNT"]) if pd.notna(row.get("UNITAMOUNT")) else None,
                "paid": float(row["PAYMENTS"]) if pd.notna(row.get("PAYMENTS")) else None,
            })
            line_count += 1
        log.info(f"Upserted {line_count} claim lines")

    log.info("ingest_synthea complete")
