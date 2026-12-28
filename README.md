
# ApexOps

### AI-Powered Data Pipeline Diagnostics and Human-in-the-Loop Repair

ApexOps is an AI-powered data engineering platform designed to investigate failed data pipelines, analyze execution logs, identify potential root causes, inspect repository source code, and generate human-reviewed repair proposals.

The platform combines a medallion data architecture, workflow orchestration, local large language models, and Model Context Protocol (MCP) integrations to provide an end-to-end pipeline investigation workflow.

## Project Overview

Investigating failed data pipelines often requires engineers to manually inspect execution logs, identify relevant source files, analyze errors, and determine appropriate fixes.

ApexOps brings these activities into a unified application while retaining human control over proposed code changes.

Users can:

- Submit failed pipeline execution logs.
- Provide a GitHub repository URL and commit SHA.
- Automatically trigger an investigation workflow.
- Analyze structured pipeline failure evidence.
- Retrieve relevant repository source code.
- Generate AI-powered repair recommendations.
- Independently verify proposed source code changes.
- Review highlighted code differences.
- Approve or reject proposed repairs.
- Apply approved changes to isolated local source copies.
- Analyze investigation and repair outcomes through a PostgreSQL-powered dashboard.

## System Architecture

```mermaid
flowchart TD

    A[Streamlit Application] --> B[Incident Evidence Storage]

    B --> C[Apache Airflow]

    C --> D[Incident Validation]

    D --> E[Evidence Integrity Verification]

    E --> F[Bronze Layer - JSON]

    F --> G[Silver Layer - PySpark and Parquet]

    G --> H[AI Investigation Worker]

    H --> I[OpenCode and Ollama]

    I <--> J[ApexOps MCP]

    I <--> K[GitHub MCP]

    H --> L[Investigation Report]

    L --> M[Source Verification]

    M --> N[Streamlit Repair Review]

    N --> O[Approve Change]

    N --> P[Reject Change]

    O --> Q[Isolated Source Copy]

    L --> R[PostgreSQL Gold Layer]

    Q --> R

    P --> R

    R --> S[Analytics Dashboard]
```

## Medallion Data Architecture

| Layer | Technology | Responsibility |
|---|---|---|
| Bronze | JSON | Preserve raw execution logs and incident evidence |
| Silver | PySpark and Parquet | Parse, classify, transform and structure log records |
| Gold | PostgreSQL and SQL | Store investigation results, repair decisions and analytical records |

## Core Features

### Evidence Preservation

Every incident receives a unique UUID.

Original execution logs are preserved alongside metadata containing repository information, file size and SHA-256 integrity information.

### Workflow Orchestration

Apache Airflow coordinates the complete investigation workflow:

1. Incident validation
2. Evidence integrity verification
3. Bronze ingestion
4. Silver transformation
5. AI investigation

### AI Investigation

ApexOps uses OpenCode with a locally hosted Qwen3 model through Ollama.

The investigation agent analyzes incident evidence and retrieves relevant source code to generate structured findings and potential repair recommendations.

### MCP Integration

ApexOps integrates two MCP servers:

- **ApexOps MCP:** Provides controlled access to structured incident evidence.
- **GitHub MCP:** Provides read-only access to repository source code.

### Human-in-the-Loop Repair

Repository source code is independently retrieved at the supplied commit SHA.

The original snippet must match exactly once before a repair can be reviewed.

Users can inspect the original code, proposed replacement and highlighted code differences before approving or rejecting a change.

Approved changes are applied only to isolated local source-file copies.

### PostgreSQL Analytics

The Gold layer stores structured investigation findings and human repair decisions.

Automatic synchronization occurs after AI investigations and recorded repair decisions.

The Streamlit dashboard displays:

- Total investigations
- Applied repairs
- Rejected repairs
- Pending reviews
- Diagnosis-only investigations

## Technology Stack

| Technology | Purpose |
|---|---|
| Python | Backend and investigation logic |
| Streamlit | User interface and analytics dashboard |
| Apache Airflow | Workflow orchestration |
| Apache Spark / PySpark | Log processing and transformation |
| JSON | Raw evidence and structured reports |
| Parquet | Silver-layer analytical storage |
| PostgreSQL | Gold-layer relational storage |
| SQL | Data modeling and analytics |
| OpenCode | AI agent execution |
| Ollama | Local LLM hosting |
| Qwen3 | AI investigation model |
| Model Context Protocol | Controlled AI tool integration |
| Docker Compose | Containerized infrastructure |
| pytest | Automated testing |
| Git | Version control |

## Project Structure

```text
ApexOps/
├── airflow/
│   ├── dags/
│   └── Dockerfile
├── app/
│   ├── main.py
│   ├── incident.py
│   ├── airflow_client.py
│   ├── mcp_server.py
│   ├── repair_review.py
│   └── dashboard.py
├── pipelines/
│   ├── bronze/
│   │   └── ingest.py
│   ├── silver/
│   │   └── transform.py
│   ├── investigation/
│   │   ├── investigate.py
│   │   ├── worker.py
│   │   └── repair.py
│   └── gold/
│       ├── schema.sql
│       └── load.py
├── data/
├── docs/
├── tests/
├── docker-compose.yml
├── opencode.json
├── requirements.txt
├── .gitignore
└── README.md
```

## Installation and Setup

### Prerequisites

- Python 3.12
- Docker Desktop
- Node.js and npm
- Ollama
- Git
- GitHub personal access token with read-only access

The following commands assume Windows PowerShell and the ApexOps project directory.

### 1. Set up the Python environment

```powershell
python -m venv .venv

Set-ExecutionPolicy -Scope Process -ExecutionPolicy RemoteSigned

.\.venv\Scripts\Activate.ps1

python -m pip install -r requirements.txt
```

### 2. Install OpenCode and the AI model

```powershell
npm.cmd install -g @opencode/cli

ollama pull qwen3:4b-instruct
```

Ensure Ollama is running.

Update the local Python executable and MCP server paths in `opencode.json` to match your project installation.

### 3. Configure database credentials

Create a local `.env` file containing:

```text
APEXOPS_DB_PASSWORD=your-generated-local-password
```

Use a unique password and do not commit this file.

### 4. Prepare data directories

```powershell
New-Item -ItemType Directory -Force data/incoming
New-Item -ItemType Directory -Force data/bronze
New-Item -ItemType Directory -Force data/silver
New-Item -ItemType Directory -Force data/investigations
```

### 5. Start Docker services

For the first installation:

```powershell
docker compose up -d --build
```

For subsequent startups:

```powershell
docker compose up -d --no-build
```

Verify the services:

```powershell
docker compose ps
```

### 6. Start the Streamlit application

In the first active application terminal:

```powershell
.\.venv\Scripts\Activate.ps1

$env:AIRFLOW_USERNAME = "admin"

$env:AIRFLOW_PASSWORD = (
    docker compose exec -T airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated |
    ConvertFrom-Json
).admin

python -m streamlit run app/main.py
```

### 7. Configure GitHub authentication

Open a separate PowerShell terminal in the project directory and activate the virtual environment.

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy RemoteSigned

.\.venv\Scripts\Activate.ps1

$token = Read-Host "Enter GitHub token" -AsSecureString

$env:GITHUB_PERSONAL_ACCESS_TOKEN = [System.Net.NetworkCredential]::new("", $token).Password
```

The GitHub token must be configured in the same terminal that runs the investigation worker.

### 8. Start the investigation worker

```powershell
python -m pipelines.investigation.worker
```

The worker monitors Airflow investigation requests and automatically synchronizes completed results with PostgreSQL.

## Accessing the Application

| Service | Address |
|---|---|
| Streamlit | http://localhost:8501 |
| Apache Airflow | http://localhost:8080 |
| PostgreSQL | localhost:5433 |

## Running an Investigation

1. Open the ApexOps Streamlit application.
2. Enter the GitHub repository URL.
3. Provide a complete commit SHA for code repair proposals.
4. Upload the failed pipeline execution log.
5. Submit the incident.
6. Monitor the investigation in Airflow.
7. Refresh the investigation reports after completion.
8. Review the AI-generated findings.
9. Verify and preview the proposed source change, if available.
10. Approve or reject the repair.

## Gold-Layer Data Model

The PostgreSQL Gold layer contains:

- `investigations`: Structured investigation results.
- `repair_decisions`: Persistent human approval and rejection records.
- `investigation_gold`: Combined analytical SQL view.

The loader uses PostgreSQL upserts and unique identifiers to prevent duplicate records during repeated synchronization.

Manual synchronization can be performed when necessary:

```powershell
python -m pipelines.gold.load
```

## Testing

Run the automated test suite:

```powershell
python -m pytest -q
```

### Demonstrated Results

During local development, ApexOps successfully demonstrated:

- Eight passing automated tests.
- End-to-end Airflow investigation execution.
- Bronze and Silver data processing.
- Local AI investigation using both MCP integrations.
- Independent source-code matching.
- Highlighted repair differences.
- Human approval and isolated repair application.
- Human rejection without source modification.
- Automatic PostgreSQL synchronization.
- Live Gold-layer analytics in Streamlit.

Historical investigation testing included the documented Apache Airflow issue:

https://github.com/apache/airflow/issues/49046

The test used condensed historical failure evidence and a source revision before the upstream fix. The original failure was not independently reproduced.

## Safety and Design Principles

- Original execution evidence is preserved.
- Repository contents and execution logs are treated as untrusted data.
- GitHub MCP is configured for read-only access.
- Repair proposals require a pinned commit SHA.
- Original source snippets are independently verified.
- Ambiguous source replacements are rejected.
- Human approval is required before local source modification.
- Duplicate or conflicting decisions are prevented.
- Credentials are maintained outside version-controlled source code.
- Local investigation records are preserved if database synchronization fails.

## Current Limitations

- AI-generated recommendations may be incorrect or incomplete.
- Source verification does not establish semantic repair correctness.
- Approved repairs modify isolated source-file copies, not complete cloned repositories.
- Repairs are not automatically executed, regression-tested or deployed.
- GitHub repositories are not automatically modified.
- Repository inspection currently targets public GitHub repositories.
- The application is intended for local development and demonstration.
- Failed Gold-layer synchronization can be recovered manually or when the worker restarts.

## Future Enhancements

- Automated sandboxed repair testing
- Isolated full-repository repair environments
- GitHub pull request generation following human approval
- Improved AI diagnostic accuracy
- Multi-file repair proposals
- Production authentication and access control
- Automated synchronization retries

## Project Status

Functional MVP completed.

ApexOps demonstrates the integration of modern data engineering, workflow orchestration, local AI agents, MCP-based repository investigation, and human-controlled repair workflows in a unified platform.
