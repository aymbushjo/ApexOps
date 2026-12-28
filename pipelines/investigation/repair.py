
import base64
import difflib
import hashlib
import json
import re
import sys

from urllib.parse import quote
from urllib.request import Request, urlopen
from uuid import UUID

from pipelines.investigation.investigate import (
    INVESTIGATION_DIR,
    SILVER_DIR,
    validate_proposed_change
)


def fetch_source(repository_url, commit_sha, file_path):
    """Retrieve the exact source file from a public GitHub repository."""

    # Extract repository owner and name
    match = re.fullmatch(
        r"https://github\.com/([A-Za-z0-9-]+)/([A-Za-z0-9_.-]+)/?",
        repository_url
    )

    if not match:
        raise ValueError("Invalid GitHub repository URL.")

    owner, repository = match.groups()

    if repository.endswith(".git"):
        repository = repository[:-4]

    if repository in {"", ".", ".."}:
        raise ValueError("Invalid repository name.")

    # Construct the GitHub API URL
    encoded_path = quote(file_path, safe="/")

    api_url = (
        f"https://api.github.com/repos/{owner}/{repository}"
        f"/contents/{encoded_path}?ref={commit_sha}"
    )

    request = Request(
        api_url,
        headers={
            "User-Agent": "ApexOps",
            "Accept": "application/vnd.github+json"
        }
    )

    # Retrieve source metadata and encoded content
    with urlopen(request, timeout=30) as response:

        payload = response.read(2000001)

    if len(payload) > 2000000:
        raise ValueError("GitHub response exceeds size limit.")

    result = json.loads(payload)

    # Verify the returned object
    if result.get("type") != "file":
        raise ValueError("The requested source is not a file.")

    if result.get("path") != file_path:
        raise ValueError("Returned source file path mismatch.")

    if result.get("encoding") != "base64":
        raise ValueError("Unsupported source encoding.")

    # Decode the original source code
    source_bytes = base64.b64decode(
        result["content"]
    )

    # Verify source file size
    if len(source_bytes) != result.get("size"):
        raise ValueError("Source file size mismatch.")

    # Construct Git blob header
    blob_header = (
        f"blob {len(source_bytes)}\0"
    ).encode("utf-8")

    # Calculate Git blob SHA
    blob_sha = hashlib.sha1(
        blob_header + source_bytes
    ).hexdigest()

    # Verify Git blob integrity
    if blob_sha != result.get("sha"):
        raise ValueError("Source file integrity check failed.")

    return source_bytes.decode("utf-8")


def verify_proposal(incident_id):
    """Verify a proposed repair and generate its code difference."""

    # Validate and normalize the incident ID
    incident_id = str(UUID(incident_id))

    # Locate the investigation report
    report_path = INVESTIGATION_DIR / f"{incident_id}.json"

    report = json.loads(
        report_path.read_text(encoding="utf-8")
    )

    # Verify investigation identity
    if report.get("incident_id") != incident_id:
        raise ValueError("Investigation incident ID mismatch.")

    # Locate original Silver evidence
    evidence_path = (
        SILVER_DIR / incident_id / "_llm_input.json"
    )

    # Verify Silver transformation completed
    if not (evidence_path.parent / "_SUCCESS").is_file():
        raise ValueError("Silver evidence is incomplete.")

    # Load original Silver evidence
    evidence = json.loads(
        evidence_path.read_text(encoding="utf-8")
    )

    # Verify evidence identity
    if evidence.get("incident_id") != incident_id:
        raise ValueError("Evidence incident ID mismatch.")

    # Verify repository information against original evidence
    for field in ["repository_url", "commit_sha"]:

        if report.get(field) != evidence.get(field):
            raise ValueError(f"{field} does not match evidence.")

    # Ensure a repair proposal exists
    if report.get("proposed_change") is None:
        raise ValueError("No repair proposal is available.")

    # Revalidate the proposed repair
    reason = validate_proposed_change(
        report,
        evidence
    )

    if reason is not None:
        raise ValueError(reason)

    # Retrieve repository details
    repository_url = report["repository_url"]

    commit_sha = report["commit_sha"]

    file_path = report["affected_file"]

    # Retrieve proposed code changes
    change = report["proposed_change"]

    original_code = change["original_code"]

    replacement_code = change["replacement_code"]

    # Independently retrieve the original source
    source = fetch_source(
        repository_url,
        commit_sha,
        file_path
    )

    # Ensure that the original snippet exists
    first_match = source.find(original_code)

    if first_match == -1:
        raise ValueError(
            "Original code does not exist in the source file."
        )

    # Reject ambiguous replacements
    if source.find(original_code, first_match + 1) != -1:
        raise ValueError(
            "Original code appears more than once."
        )

    # Prepare updated source in memory only
    updated_source = source.replace(
        original_code,
        replacement_code,
        1
    )

    # Generate a unified code difference
    code_diff = "".join(
        difflib.unified_diff(
            source.splitlines(keepends=True),
            updated_source.splitlines(keepends=True),
            fromfile=f"a/{file_path}",
            tofile=f"b/{file_path}"
        )
    )

    # Create a fingerprint for the exact reviewed change
    proposal_data = {
        "incident_id": incident_id,
        "repository_url": repository_url,
        "commit_sha": commit_sha,
        "affected_file": file_path,
        "original_code": original_code,
        "replacement_code": replacement_code,
        "source_sha256": hashlib.sha256(
            source.encode("utf-8")
        ).hexdigest()
    }

    # Generate a unique proposal identifier
    proposal_id = hashlib.sha256(
        json.dumps(
            proposal_data,
            sort_keys=True
        ).encode("utf-8")
    ).hexdigest()

    # Return the verified repair proposal
    return {
        "incident_id": incident_id,
        "proposal_id": proposal_id,
        "repository_url": repository_url,
        "commit_sha": commit_sha,
        "affected_file": file_path,
        "source_verified": True,
        "repair_tested": False,
        "approval_status": "pending",
        "original_code": original_code,
        "replacement_code": replacement_code,
        "explanation": change["explanation"],
        "source_sha256": proposal_data["source_sha256"],
        "original_source": source,
        "updated_source": updated_source,
        "diff": code_diff
    }


if __name__ == "__main__":

    # Ensure an incident ID was provided
    if len(sys.argv) != 2:
        raise ValueError("Provide an incident ID.")

    # Verify the proposed repair
    verification = verify_proposal(sys.argv[1])

    # Display verification results
    print("Source verification successful.")
    print("Affected file:", verification["affected_file"])
    print("Proposal ID:", verification["proposal_id"])
    print("Approval status:", verification["approval_status"])
    print("Repair tested:", verification["repair_tested"])

    # Display the proposed code difference
    print("\nProposed code diff:\n")
    print(verification["diff"])
