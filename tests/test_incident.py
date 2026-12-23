import json
import hashlib
import pytest

from app.incident import create_incident, MAX_LOG_SIZE


def test_create_valid_incident(tmp_path):

    log_content = b"INFO Started\nERROR Database connection failed"

    # Create an incident using temporary storage
    result = create_incident(
        repo_url="https://github.com/apache/airflow",
        commit_sha="",
        log_name="pipeline.log",
        log_content=log_content,
        storage_dir=tmp_path
    )

    # Locate the generated incident directory
    incident_folder = tmp_path / result["incident_id"]

    # Verify the directory and files exist
    assert incident_folder.is_dir()
    assert (incident_folder / "metadata.json").is_file()
    assert (incident_folder / "execution.log").is_file()

    # Verify original log content is preserved
    saved_log = (incident_folder / "execution.log").read_bytes()

    assert saved_log == log_content

    # Read the stored metadata
    metadata = json.loads(
        (incident_folder / "metadata.json").read_text(
            encoding="utf-8"
        )
    )

    # Verify important metadata fields
    assert metadata == result
    assert metadata["status"] == "submitted"
    assert metadata["repository_url"] == (
        "https://github.com/apache/airflow"
    )
    assert metadata["commit_sha"] is None
    assert metadata["log_size_bytes"] == len(log_content)

    # Verify the evidence fingerprint
    expected_hash = hashlib.sha256(log_content).hexdigest()

    assert metadata["log_sha256"] == expected_hash


def test_unique_incident_ids(tmp_path):

    inputs = {
        "repo_url": "https://github.com/apache/airflow",
        "commit_sha": "a" * 40,
        "log_name": "pipeline.log",
        "log_content": b"ERROR Pipeline failed",
        "storage_dir": tmp_path
    }

    first = create_incident(**inputs)
    second = create_incident(**inputs)

    assert first["incident_id"] != second["incident_id"]
    assert first["commit_sha"] == "a" * 40
    assert len(list(tmp_path.iterdir())) == 2


@pytest.mark.parametrize(
    "field, invalid_value",
    [
        ("repo_url", "https://example.com/repository"),
        ("repo_url", "https://github.com/apache/.."),
        ("commit_sha", "invalid-sha"),
        ("log_content", b""),
        ("log_name", "program.exe"),
        ("log_content", b"x" * (MAX_LOG_SIZE + 1))
    ]
)
def test_invalid_incident(field, invalid_value, tmp_path):

    # Start with valid inputs
    inputs = {
        "repo_url": "https://github.com/apache/airflow",
        "commit_sha": "",
        "log_name": "pipeline.log",
        "log_content": b"ERROR Pipeline failed",
        "storage_dir": tmp_path
    }

    # Replace one valid input with an invalid input
    inputs[field] = invalid_value

    # Verify the invalid input is rejected
    with pytest.raises(ValueError):
        create_incident(**inputs)

    # Verify no incident was created
    assert list(tmp_path.iterdir()) == []