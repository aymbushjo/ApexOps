import json
from pathlib import Path
from uuid import UUID
from mcp.server import MCPServer


# Locate the Silver layer
SILVER_DIR = (
    Path(__file__).resolve().parents[1]
    / "data"
    / "silver"
)


# Initialize the ApexOps MCP server
mcp = MCPServer("ApexOps")

# Makes the function available as an MCP tool
@mcp.tool()
def get_incident_evidence(incident_id: str) -> dict:
    """
    Retrieve structured Silver-layer evidence
    for a specific pipeline incident.
    """

    # Validate the incident ID
    incident_id = str(UUID(incident_id))

    # Locate the incident evidence
    incident_dir = SILVER_DIR / incident_id
    evidence_path = incident_dir / "_llm_input.json"

    # Verify that Spark completed the Parquet write
    if not (incident_dir / "_SUCCESS").is_file():
        raise FileNotFoundError(
            "Silver transformation is not complete."
        )

    # Verify that LLM-ready evidence exists
    if not evidence_path.is_file():
        raise FileNotFoundError(
            "Incident evidence was not found."
        )

    # Read the structured evidence
    with evidence_path.open("r", encoding="utf-8") as file:
        evidence = json.load(file)

    # Verify the incident identity
    if evidence.get("incident_id") != incident_id:
        raise ValueError("Incident ID mismatch.")

    return evidence


# Start the MCP server
if __name__ == "__main__":
    mcp.run(transport="stdio")