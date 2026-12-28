
import hashlib
import json
import re

from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID

from pipelines.investigation.repair import verify_proposal

from pipelines.gold.load import sync_gold


PROJECT_ROOT = Path(__file__).resolve().parents[1]

REPAIR_DIR = PROJECT_ROOT / "data" / "repairs"


def decision_directory(incident_id, proposal_id):
    """Locate the directory for a specific repair proposal."""

    incident_id = str(UUID(incident_id))

    if not re.fullmatch(r"[0-9a-f]{64}", proposal_id):

        raise ValueError("Invalid proposal ID.")

    return REPAIR_DIR / incident_id / proposal_id


def get_decision(incident_id, proposal_id):
    """Retrieve an existing approval or rejection."""

    directory = decision_directory(
        incident_id,
        proposal_id
    )

    decision_path = directory / "decision.json"

    if not decision_path.is_file():

        return None

    decision = json.loads(
        decision_path.read_text(encoding="utf-8")
    )

    if decision.get("incident_id") != str(UUID(incident_id)):

        raise ValueError("Decision incident ID mismatch.")

    if decision.get("proposal_id") != proposal_id:

        raise ValueError("Decision proposal ID mismatch.")

    return decision


def record_decision(incident_id, proposal_id, approved):
    """Record a human decision and apply an approved local repair."""

    incident_id = str(UUID(incident_id))

    directory = decision_directory(
        incident_id,
        proposal_id
    )

    if type(approved) is not bool:

        raise ValueError("Invalid approval decision.")

    # Prevent duplicate or conflicting decisions
    if directory.exists():

        raise ValueError(
            "This proposal has already been reviewed."
        )

    # Verify the proposal again
    proposal = verify_proposal(incident_id)

    # Ensure the exact reviewed proposal is being applied
    if proposal["proposal_id"] != proposal_id:

        raise ValueError(
            "The proposal has changed. Review it again."
        )

    # Create the incident repair directory
    directory.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    status = "applied" if approved else "rejected"

    decision = {
        "incident_id": incident_id,
        "proposal_id": proposal_id,
        "repository_url": proposal["repository_url"],
        "commit_sha": proposal["commit_sha"],
        "affected_file": proposal["affected_file"],
        "status": status,
        "source_verified": True,
        "repair_tested": False,
        "decided_at": datetime.now(
            timezone.utc
        ).isoformat(),
        "proposed_change": {
            "original_code": proposal["original_code"],
            "replacement_code": proposal["replacement_code"]
        },
        "implemented_change": None,
        "explanation": proposal["explanation"],
        "output_location": None,
        "patched_sha256": None
    }

    # Prepare files before publishing the final decision
    with TemporaryDirectory(
        dir=directory.parent
    ) as temporary_folder:

        staged_directory = (
            Path(temporary_folder) / "decision"
        )

        staged_directory.mkdir()

        if approved:

            original_source = proposal["original_source"]

            updated_source = proposal["updated_source"]

            original_path = (
                staged_directory / "original_source.txt"
            )

            patched_path = (
                staged_directory / "patched_source.txt"
            )

            # Save the original source
            original_path.write_bytes(
                original_source.encode("utf-8")
            )

            # Save the modified isolated source copy
            patched_path.write_bytes(
                updated_source.encode("utf-8")
            )

            # Preserve the reviewed code difference
            (staged_directory / "change.diff").write_text(
                proposal["diff"],
                encoding="utf-8"
            )

            # Record what was actually implemented
            decision["implemented_change"] = {
                "original_code": proposal["original_code"],
                "replacement_code": proposal["replacement_code"]
            }

            decision["output_location"] = str(
                directory / "patched_source.txt"
            )

            decision["patched_sha256"] = hashlib.sha256(
                updated_source.encode("utf-8")
            ).hexdigest()

        # Save the complete approval or rejection record
        decision_path = staged_directory / "decision.json"

        decision_path.write_text(
            json.dumps(decision, indent=4),
            encoding="utf-8"
        )

        # Publish the completed decision
        staged_directory.rename(directory)

    # Synchronize the saved decision with PostgreSQL
    try:

        sync_gold()

        decision["gold_synced"] = True

        print(
            "Repair decision synchronized with Gold layer.",
            flush=True
        )

    except Exception as error:

        # Preserve the local decision if PostgreSQL is unavailable
        decision["gold_synced"] = False

        print(
            f"Gold synchronization deferred: {type(error).__name__}",
            flush=True
        )

    return decision
