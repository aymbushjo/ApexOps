import json
import uuid
import hashlib
import re

from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory


# Project root directory
PROJECT_ROOT = Path(__file__).resolve().parents[1]

# Incoming evidence storage directory
INCOMING_DIR = PROJECT_ROOT / "data" / "incoming"

MAX_LOG_SIZE = 10 * 1024 * 1024


def validate_repository(repo_url):
    """Validate the basic format of a GitHub repository URL."""

    repo_url = repo_url.strip().rstrip("/")

    pattern = (
        r"https://github\.com/"
        r"[A-Za-z0-9-]+/"
        r"[A-Za-z0-9_.-]+"
    )

    if not re.fullmatch(pattern, repo_url):
        raise ValueError("Enter a valid GitHub repository URL.")

    if repo_url.rsplit("/", 1)[-1] in {".", ".."}:
        raise ValueError("Invalid repository name.")

    return repo_url


def create_incident(
    repo_url,
    commit_sha,
    log_name,
    log_content,
    storage_dir=INCOMING_DIR
):
    """Create an incident and preserve its submitted evidence."""

    # Validate repository URL
    repo_url = validate_repository(repo_url)

    # Validate the optional commit SHA
    commit_sha = commit_sha.strip()

    if commit_sha and not re.fullmatch(
        r"[0-9a-fA-F]{40}", commit_sha
    ):
        raise ValueError("Commit SHA must contain 40 hexadecimal characters.")

    # Validate log content
    if not log_content:
        raise ValueError("The log file is empty.")

    if len(log_content) > MAX_LOG_SIZE:
        raise ValueError("The log file exceeds 10 MB.")

    if Path(log_name).suffix.lower() not in {
        ".log", ".txt", ".json"
    }:
        raise ValueError("Unsupported log file format.")

    # Generate a unique incident ID
    incident_id = str(uuid.uuid4())

    # Record the current UTC time
    submitted_at = datetime.now(timezone.utc).isoformat()

    # Calculate a fingerprint of the original log
    log_hash = hashlib.sha256(log_content).hexdigest()

    # Prepare incident metadata
    metadata = {
        "incident_id": incident_id,
        "repository_url": repo_url,
        "commit_sha": commit_sha or None,
        "submitted_at": submitted_at,
        "status": "submitted",
        "original_filename": log_name,
        "log_size_bytes": len(log_content),
        "log_sha256": log_hash
    }

    # Create the incoming evidence directory
    storage_dir = Path(storage_dir)
    storage_dir.mkdir(parents=True, exist_ok=True)

    # Prepare both files before publishing the incident
    with TemporaryDirectory(dir=storage_dir) as temporary_dir:

        incident_folder = Path(temporary_dir) / incident_id
        incident_folder.mkdir()

        # Store the original log bytes without modifying them
        (incident_folder / "execution.log").write_bytes(
            log_content
        )

        # Store incident metadata as JSON
        (incident_folder / "metadata.json").write_text(
            json.dumps(metadata, indent=4),
            encoding="utf-8"
        )

        # Move the completed incident into incoming storage
        incident_folder.rename(storage_dir / incident_id)

    return metadata