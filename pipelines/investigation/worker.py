
import json
import os
import time

from pathlib import Path
from uuid import UUID

from pipelines.investigation.investigate import investigate_incident

from pipelines.gold.load import sync_gold


# Locate project directory
PROJECT_ROOT = Path(__file__).resolve().parents[2]

INVESTIGATION_DIR = PROJECT_ROOT / "data" / "investigations"

REQUEST_DIR = INVESTIGATION_DIR / "requests"

STATUS_DIR = INVESTIGATION_DIR / "status"


def synchronize_gold():
    """Synchronize completed records with PostgreSQL."""

    try:

        print("Synchronizing Gold layer...", flush=True)

        result = sync_gold()

        print(
            "Gold-layer synchronization successful.",
            flush=True
        )

        print(
            "Investigation reports processed:",
            result["investigations"],
            flush=True
        )

        print(
            "Repair decisions processed:",
            result["repair_decisions"],
            flush=True
        )

        return "success"

    except Exception as error:

        print(
            f"Gold synchronization deferred: {type(error).__name__}",
            flush=True
        )

        print(
            "Local investigation records have been preserved.",
            flush=True
        )

        return "pending"


def write_status(
    request_id,
    incident_id,
    state,
    error=None,
    gold_status=None
):
    """Publish investigation completion status."""

    status = {
        "request_id": request_id,
        "incident_id": incident_id,
        "state": state,
        "error": error,
        "gold_status": gold_status
    }

    status_path = STATUS_DIR / f"{request_id}.json"

    temporary_path = status_path.with_suffix(".tmp")

    temporary_path.write_text(
        json.dumps(status, indent=4),
        encoding="utf-8"
    )

    temporary_path.replace(status_path)


def process_request(request_path):
    """Process a single investigation request."""

    request_id = str(UUID(request_path.stem))

    status_path = STATUS_DIR / f"{request_id}.json"

    # Skip requests that have already been processed
    if status_path.exists():
        return

    incident_id = None

    try:

        # Read the Airflow request
        request = json.loads(
            request_path.read_text(encoding="utf-8")
        )

        incident_id = str(UUID(request["incident_id"]))

        if request["request_id"] != request_id:

            raise ValueError("Request ID mismatch.")

        # Do not start expired requests
        if time.time() >= request["expires_at"]:

            raise TimeoutError(
                "Investigation request expired."
            )

        print(
            f"Processing incident: {incident_id}",
            flush=True
        )

        # Execute the existing AI investigation
        investigate_incident(incident_id)

        # Synchronize completed results with PostgreSQL
        gold_status = synchronize_gold()

        # Notify Airflow of successful completion
        write_status(
            request_id,
            incident_id,
            "success",
            gold_status=gold_status
        )

        print(
            f"Investigation successful: {incident_id}",
            flush=True
        )

    except Exception as error:

        # Notify Airflow of failed investigation
        write_status(
            request_id,
            incident_id,
            "failed",
            error=type(error).__name__
        )

        print(
            f"Investigation failed: {type(error).__name__}",
            flush=True
        )


def run_worker():
    """Continuously monitor investigation requests."""

    # Verify GitHub authentication is available
    if not os.environ.get("GITHUB_PERSONAL_ACCESS_TOKEN"):

        raise RuntimeError(
            "GitHub token is not configured."
        )

    # Create shared directories
    REQUEST_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    STATUS_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    print(
        "ApexOps investigation worker started.",
        flush=True
    )

    # Synchronize previously saved local records on startup
    synchronize_gold()

    print(
        "Waiting for investigation requests...",
        flush=True
    )

    while True:

        for request_path in sorted(
            REQUEST_DIR.glob("*.json")
        ):

            process_request(request_path)

        time.sleep(2)


if __name__ == "__main__":

    try:

        run_worker()

    except KeyboardInterrupt:

        print("\nInvestigation worker stopped.")
