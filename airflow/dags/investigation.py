import hashlib
import json
import subprocess

from datetime import datetime, timezone
from pathlib import Path
from uuid import UUID

from airflow.sdk import dag, task, Param, get_current_context


INCOMING_DIR = Path("/workspace/incoming")


# Execute a PySpark pipeline
def run_spark_job(script_path, incident_id):

    subprocess.run(
        [
            "/opt/spark/bin/spark-submit",
            "--master", "local[2]",
            "--driver-memory", "768m",
            "--conf", "spark.ui.enabled=false",
            script_path,
            incident_id
        ],
        check=True
    )


# Define the ApexOps investigation workflow
@dag(
    dag_id="apexops_investigation",
    description="ApexOps pipeline investigation workflow",
    schedule=None,
    start_date=datetime(2026, 12, 23, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["apexops"],
    params={
        "incident_id": Param(
            "",
            type="string",
            description="UUID of the submitted incident"
        )
    }
)
def apexops_investigation():

    # Task 1: Validate the submitted incident
    @task
    def validate_incident():

        context = get_current_context()
        incident_id = context["params"]["incident_id"]

        # Validate and normalize the UUID
        incident_id = str(UUID(incident_id))

        incident_folder = INCOMING_DIR / incident_id

        # Check whether the required evidence exists
        if not (incident_folder / "metadata.json").is_file():
            raise FileNotFoundError("Incident metadata not found")

        if not (incident_folder / "execution.log").is_file():
            raise FileNotFoundError("Execution log not found")

        print(f"Incident validated: {incident_id}")

        return incident_id


    # Task 2: Verify the integrity of the original evidence
    @task
    def verify_evidence(incident_id):

        incident_folder = INCOMING_DIR / incident_id

        # Read the stored metadata
        metadata = json.loads(
            (incident_folder / "metadata.json").read_text(
                encoding="utf-8"
            )
        )

        # Read the original execution log
        log_content = (
            incident_folder / "execution.log"
        ).read_bytes()

        # Verify incident identity
        if metadata["incident_id"] != incident_id:
            raise ValueError("Incident ID mismatch")

        # Verify file size
        if len(log_content) != metadata["log_size_bytes"]:
            raise ValueError("Log size mismatch")

        # Calculate SHA-256 hash
        calculated_hash = hashlib.sha256(
            log_content
        ).hexdigest()

        # Verify evidence integrity
        if calculated_hash != metadata["log_sha256"]:
            raise ValueError("Evidence integrity check failed")

        print("Evidence integrity verified successfully")

        return incident_id


    # Task 3: Execute the Bronze ingestion pipeline
    @task
    def bronze_ingestion(incident_id):

        run_spark_job(
            "/workspace/pipelines/bronze/ingest.py",
            incident_id
        )

        print("Bronze ingestion completed successfully")

        return incident_id


    # Task 4: Execute the Silver transformation pipeline
    @task
    def silver_transformation(incident_id):

        run_spark_job(
            "/workspace/pipelines/silver/transform.py",
            incident_id
        )

        print("Silver transformation completed successfully")

        return incident_id


    # Define the task execution order
    validated_id = validate_incident()

    verified_id = verify_evidence(validated_id)

    bronze_id = bronze_ingestion(verified_id)

    silver_transformation(bronze_id)


# Register the DAG with Airflow
investigation_dag = apexops_investigation()