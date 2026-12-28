
import json
import os

import psycopg

from dotenv import load_dotenv
from pathlib import Path
from psycopg.types.json import Jsonb
from uuid import UUID


# Project directories
PROJECT_ROOT = Path(__file__).resolve().parents[2]

INVESTIGATION_DIR = (
    PROJECT_ROOT / "data" / "investigations"
)

REPAIR_DIR = (
    PROJECT_ROOT / "data" / "repairs"
)

SCHEMA_PATH = Path(__file__).with_name("schema.sql")


def get_connection():
    """Establish a connection to PostgreSQL."""

    # Load database credentials
    load_dotenv(PROJECT_ROOT / ".env")

    password = os.getenv("APEXOPS_DB_PASSWORD")

    if not password:
        raise RuntimeError(
            "PostgreSQL password is not configured."
        )

    return psycopg.connect(
        host="127.0.0.1",
        port=5433,
        dbname="apexops",
        user="apexops",
        password=password,
        connect_timeout=5
    )


def json_value(value):
    """Convert Python objects to PostgreSQL JSONB values."""

    if value is None:
        return None

    return Jsonb(value)


def initialize_database(connection):
    """Create the Gold-layer tables and SQL view."""

    schema = SCHEMA_PATH.read_text(
        encoding="utf-8"
    )

    connection.execute(schema)


def load_investigations(connection):
    """Load completed investigation reports into PostgreSQL."""

    count = 0

    query = """
        INSERT INTO investigations (
            incident_id,
            repository_url,
            commit_sha,
            error,
            suspected_root_cause,
            affected_file,
            recommended_change,
            supporting_log_lines,
            proposed_change,
            report_json
        )
        VALUES (
            %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s
        )

        ON CONFLICT (incident_id)

        DO UPDATE SET
            repository_url = EXCLUDED.repository_url,
            commit_sha = EXCLUDED.commit_sha,
            error = EXCLUDED.error,
            suspected_root_cause =
                EXCLUDED.suspected_root_cause,
            affected_file = EXCLUDED.affected_file,
            recommended_change =
                EXCLUDED.recommended_change,
            supporting_log_lines =
                EXCLUDED.supporting_log_lines,
            proposed_change = EXCLUDED.proposed_change,
            report_json = EXCLUDED.report_json,
            processed_at = NOW()

        WHERE investigations.report_json
            IS DISTINCT FROM EXCLUDED.report_json;
    """

    for report_path in INVESTIGATION_DIR.glob("*.json"):

        # Process only valid incident report filenames
        try:

            incident_id = str(UUID(report_path.stem))

        except ValueError:

            continue

        report = json.loads(
            report_path.read_text(encoding="utf-8")
        )

        # Verify incident identity
        if report.get("incident_id") != incident_id:

            raise ValueError(
                "Investigation report incident ID mismatch."
            )

        # Insert or update the investigation record
        connection.execute(
            query,
            (
                incident_id,
                report.get("repository_url"),
                report.get("commit_sha"),
                report.get("error"),
                report.get("suspected_root_cause"),
                report.get("affected_file"),
                report.get("recommended_change"),
                json_value(
                    report.get("supporting_log_lines", [])
                ),
                json_value(
                    report.get("proposed_change")
                ),
                Jsonb(report)
            )
        )

        count += 1

    return count


def load_repair_decisions(connection):
    """Load human approval and rejection records."""

    count = 0

    query = """
        INSERT INTO repair_decisions (
            proposal_id,
            incident_id,
            repository_url,
            commit_sha,
            affected_file,
            proposed_change,
            implemented_change,
            status,
            source_verified,
            repair_tested,
            explanation,
            output_location,
            patched_sha256,
            decided_at
        )
        VALUES (
            %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s,
            %s, %s, %s, %s
        )

        ON CONFLICT (proposal_id)
        DO NOTHING;
    """

    for decision_path in REPAIR_DIR.glob(
        "*/*/decision.json"
    ):

        decision = json.loads(
            decision_path.read_text(encoding="utf-8")
        )

        incident_id = str(
            UUID(decision["incident_id"])
        )

        proposal_id = decision["proposal_id"]

        # Verify the decision's stored location
        if decision_path.parent.name != proposal_id:

            raise ValueError(
                "Repair proposal ID mismatch."
            )

        if decision_path.parent.parent.name != incident_id:

            raise ValueError(
                "Repair incident ID mismatch."
            )

        # Insert the immutable human decision
        connection.execute(
            query,
            (
                proposal_id,
                incident_id,
                decision.get("repository_url"),
                decision.get("commit_sha"),
                decision.get("affected_file"),
                Jsonb(decision["proposed_change"]),
                json_value(
                    decision.get("implemented_change")
                ),
                decision["status"],
                decision["source_verified"],
                decision["repair_tested"],
                decision.get("explanation"),
                decision.get("output_location"),
                decision.get("patched_sha256"),
                decision["decided_at"]
            )
        )

        count += 1

    return count


def sync_gold():
    """Synchronize investigation and repair records to Gold."""

    with get_connection() as connection:

        # Prevent simultaneous Gold synchronization
        connection.execute(
            "SELECT pg_advisory_xact_lock(726419)"
        )

        # Initialize PostgreSQL tables
        initialize_database(connection)

        # Load completed investigations
        investigation_count = load_investigations(
            connection
        )

        # Load recorded human decisions
        decision_count = load_repair_decisions(
            connection
        )

    return {
        "investigations": investigation_count,
        "repair_decisions": decision_count
    }


if __name__ == "__main__":

    print("Starting Gold-layer synchronization...")

    result = sync_gold()

    print("Gold-layer synchronization completed.")

    print(
        "Investigation reports processed:",
        result["investigations"]
    )

    print(
        "Repair decisions processed:",
        result["repair_decisions"]
    )
