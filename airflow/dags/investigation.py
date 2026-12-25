import hashlib
import json
import subprocess
import time

from datetime import datetime, timezone, timedelta
from pathlib import Path
from uuid import UUID, uuid4

from airflow.sdk import dag, task, Param, get_current_context


INCOMING_DIR = Path("/workspace/incoming")

INVESTIGATION_DIR = Path("/workspace/investigations")

REQUEST_DIR = INVESTIGATION_DIR / "requests"

STATUS_DIR = INVESTIGATION_DIR / "status"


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


    # Task 2: Verify original evidence integrity
    @task
    def verify_evidence(incident_id):

        incident_folder = INCOMING_DIR / incident_id

        # Read stored metadata
        metadata = json.loads(
            (incident_folder / "metadata.json").read_text(
                encoding="utf-8"
            )
        )

        # Read original execution log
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


    # Task 3: Bronze ingestion
    @task
    def bronze_ingestion(incident_id):

        run_spark_job(
            "/workspace/pipelines/bronze/ingest.py",
            incident_id
        )

        print("Bronze ingestion completed successfully")

        return incident_id


    # Task 4: Silver transformation
    @task
    def silver_transformation(incident_id):

        run_spark_job(
            "/workspace/pipelines/silver/transform.py",
            incident_id
        )

        print("Silver transformation completed successfully")

        return incident_id


    # Task 5: AI investigation
    @task(execution_timeout=timedelta(minutes=9))
    def ai_investigation(incident_id):

        REQUEST_DIR.mkdir(
            parents=True,
            exist_ok=True
        )

        STATUS_DIR.mkdir(
            parents=True,
            exist_ok=True
        )

        # Create unique investigation request ID
        request_id = str(uuid4())

        request_path = REQUEST_DIR / f"{request_id}.json"

        status_path = STATUS_DIR / f"{request_id}.json"

        # Allow up to eight minutes for investigation
        timeout_seconds = 480

        request = {
            "request_id": request_id,
            "incident_id": incident_id,
            "expires_at": time.time() + timeout_seconds
        }

        # Publish request atomically
        temporary_path = request_path.with_suffix(".tmp")

        temporary_path.write_text(
            json.dumps(request, indent=4),
            encoding="utf-8"
        )

        temporary_path.replace(request_path)

        print(f"Investigation requested: {request_id}")

        # Wait for the Windows worker
        deadline = time.monotonic() + timeout_seconds

        while time.monotonic() < deadline:

            if status_path.is_file():

                status = json.loads(
                    status_path.read_text(encoding="utf-8")
                )

                # Verify the completion belongs to this request
                if status["request_id"] != request_id:
                    raise ValueError("Request ID mismatch")

                if status["state"] == "failed":
                    raise RuntimeError(
                        f"AI investigation failed: {status['error']}"
                    )

                if status["incident_id"] != incident_id:
                    raise ValueError("Incident ID mismatch")

                if status["state"] != "success":
                    raise ValueError("Invalid investigation status")

                # Verify investigation output exists
                result_path = (
                    INVESTIGATION_DIR / f"{incident_id}.json"
                )

                if not result_path.is_file():
                    raise FileNotFoundError(
                        "Investigation output not found"
                    )

                result = json.loads(
                    result_path.read_text(encoding="utf-8")
                )

                if result["incident_id"] != incident_id:
                    raise ValueError("Investigation result mismatch")

                print("AI investigation completed successfully")

                return incident_id

            time.sleep(2)

        raise TimeoutError("AI investigation timed out")


    # Define task execution order
    validated_id = validate_incident()

    verified_id = verify_evidence(validated_id)

    bronze_id = bronze_ingestion(verified_id)

    silver_id = silver_transformation(bronze_id)

    ai_investigation(silver_id)


# Register the DAG
investigation_dag = apexops_investigation()