
import json
import requests
import streamlit as st

from uuid import UUID

from app.incident import create_incident

from app.airflow_client import trigger_investigation

from app.dashboard import render_dashboard

from app.repair_review import (
    get_decision,
    record_decision
)

from pipelines.investigation.investigate import (
    INVESTIGATION_DIR
)

from pipelines.investigation.repair import (
    verify_proposal
)


# --------------------------------------------------
# Application configuration
# --------------------------------------------------

st.set_page_config(
    page_title="ApexOps",
    page_icon="⚙️",
    layout="wide"
)

st.title("ApexOps")

st.caption(
    "AI-Powered Pipeline Diagnostics and Human-Approved Repair"
)


# --------------------------------------------------
# PostgreSQL analytics dashboard
# --------------------------------------------------

render_dashboard()

st.divider()


# --------------------------------------------------
# New incident submission
# --------------------------------------------------

st.subheader("New Investigation")

with st.form("incident_form"):

    repo_url = st.text_input(
        "GitHub Repository URL",
        placeholder="https://github.com/owner/repository"
    )

    commit_sha = st.text_input(
        "Failed Commit SHA (Optional)"
    )

    log_file = st.file_uploader(
        "Upload Pipeline Execution Logs",
        type=["log", "txt", "json"],
        max_upload_size=10
    )

    submitted = st.form_submit_button(
        "Submit Incident",
        type="primary"
    )


# Process the submitted incident
if submitted:

    if log_file is None:

        st.error(
            "Please upload a pipeline log file."
        )

    else:

        try:

            # Store incident evidence
            incident = create_incident(
                repo_url=repo_url,
                commit_sha=commit_sha,
                log_name=log_file.name,
                log_content=log_file.getvalue()
            )

            # Display successful submission
            st.success(
                "Incident created successfully!"
            )

            st.subheader("Incident Details")

            st.write(
                "Incident ID:",
                incident["incident_id"]
            )

            st.write(
                "Repository:",
                incident["repository_url"]
            )

            st.write(
                "Commit SHA:",
                incident["commit_sha"] or "Not provided"
            )

            st.write(
                "Submitted At:",
                incident["submitted_at"]
            )

            st.write(
                "File Size:",
                incident["log_size_bytes"],
                "bytes"
            )

            st.write(
                "Evidence Status:",
                incident["status"]
            )

            # Automatically trigger Airflow
            try:

                with st.spinner(
                    "Triggering investigation..."
                ):

                    dag_run_id = trigger_investigation(
                        incident["incident_id"]
                    )

                st.divider()

                st.subheader(
                    "Investigation Details"
                )

                st.success(
                    "Airflow investigation triggered successfully!"
                )

                st.write(
                    "DAG Run ID:",
                    dag_run_id
                )

                st.info(
                    "Monitor the workflow in Airflow. "
                    "Refresh the investigation reports after completion."
                )

                st.link_button(
                    "Open Airflow Dashboard",
                    "http://localhost:8080/dags/apexops_investigation"
                )

            # Handle Airflow errors separately
            except (
                requests.RequestException,
                RuntimeError,
                KeyError,
                ValueError
            ) as error:

                st.warning(
                    "Incident evidence has been stored, "
                    "but the Airflow trigger could not be confirmed."
                )

                st.caption(
                    f"Error: {error}"
                )

        # Handle invalid user inputs
        except ValueError as error:

            st.error(str(error))

        # Handle file storage errors
        except OSError:

            st.error(
                "Unable to store incident evidence."
            )


# --------------------------------------------------
# Investigation results dashboard
# --------------------------------------------------

st.divider()

st.header("Investigation Reports")


# Display PostgreSQL synchronization status
if "gold_sync_result" in st.session_state:

    gold_synced = st.session_state.pop(
        "gold_sync_result"
    )

    if gold_synced:

        st.success(
            "Repair decision successfully synchronized "
            "with PostgreSQL."
        )

    else:

        st.warning(
            "The repair decision was saved locally, "
            "but PostgreSQL synchronization is pending."
        )


# Refresh investigation reports
st.button("Refresh Reports")


# Locate completed investigation reports
report_files = []

if INVESTIGATION_DIR.exists():

    for path in INVESTIGATION_DIR.glob("*.json"):

        try:

            UUID(path.stem)

            report_files.append(path)

        except ValueError:

            continue

    # Display the newest investigations first
    report_files.sort(
        key=lambda path: path.stat().st_mtime,
        reverse=True
    )


# Handle cases where no investigations exist
if not report_files:

    st.info(
        "No completed investigations are available."
    )

    st.stop()


# Select a completed investigation
incident_ids = [
    path.stem
    for path in report_files
]

selected_incident = st.selectbox(
    "Select Investigation",
    incident_ids
)

report_path = (
    INVESTIGATION_DIR / f"{selected_incident}.json"
)


# Read the selected investigation report
try:

    report = json.loads(
        report_path.read_text(
            encoding="utf-8"
        )
    )

except (OSError, ValueError):

    st.error(
        "Unable to load investigation report."
    )

    st.stop()


# --------------------------------------------------
# AI investigation findings
# --------------------------------------------------

st.subheader("AI Investigation Findings")

col1, col2 = st.columns(2)

with col1:

    st.markdown("**Repository**")

    st.text(
        report.get("repository_url")
        or "Not available"
    )

with col2:

    st.markdown("**Affected File**")

    st.text(
        report.get("affected_file")
        or "Not identified"
    )


# Display observed errors
st.markdown("**Observed Error**")

st.code(
    report.get("error")
    or "No observed error",
    language="text"
)


# Display suspected root cause
st.markdown("**Suspected Root Cause**")

st.text(
    report.get("suspected_root_cause")
    or "Insufficient evidence to identify the root cause."
)


# Display AI recommendation
st.markdown("**Recommended Change**")

st.text(
    report.get("recommended_change")
    or "No specific recommendation available."
)


# Display supporting log lines
st.markdown("**Supporting Log Lines**")

st.write(
    report.get(
        "supporting_log_lines",
        []
    )
)


# --------------------------------------------------
# Human-in-the-loop repair review
# --------------------------------------------------

st.divider()

st.header("Repair Review")

change = report.get("proposed_change")


# Handle investigations without repair proposals
if change is None:

    st.info(
        "No specific code repair is available for this incident."
    )

    st.caption(
        report.get(
            "proposal_note",
            ""
        )
    )

    st.stop()


# Retrieve any previously verified proposal
preview = st.session_state.get(
    "repair_preview"
)


# Ensure preview belongs to the selected investigation
if preview is not None:

    if (
        preview["incident_id"] != selected_incident
        or preview["repository_url"] != report.get("repository_url")
        or preview["commit_sha"] != report.get("commit_sha")
        or preview["affected_file"] != report.get("affected_file")
        or preview["original_code"] != change.get("original_code")
        or preview["replacement_code"] != change.get("replacement_code")
        or preview["explanation"] != change.get("explanation")
    ):

        preview = None

        st.session_state.pop(
            "repair_preview",
            None
        )


# Independently verify repository source code
if st.button(
    "Verify Source and Preview Change",
    type="primary"
):

    st.session_state.pop(
        "repair_preview",
        None
    )

    preview = None

    try:

        with st.spinner(
            "Verifying repository source code..."
        ):

            preview = verify_proposal(
                selected_incident
            )

        st.session_state[
            "repair_preview"
        ] = preview

    except Exception as error:

        st.error(
            f"Source verification failed: {error}"
        )


# Prevent approval before source verification
if preview is None:

    st.info(
        "Verify the original source code "
        "before approving a repair."
    )

    st.stop()


# --------------------------------------------------
# Verified repair proposal
# --------------------------------------------------

st.success(
    "Original source code successfully verified."
)

st.warning(
    "Source verification does not establish repair correctness. "
    "The proposed repair has not been executed or tested."
)


# Display repair explanation
st.markdown("**Proposed Repair Explanation**")

st.text(
    preview["explanation"]
)


# Display original and proposed code side by side
original_column, replacement_column = st.columns(2)

with original_column:

    st.subheader("Original Code")

    st.code(
        preview["original_code"],
        language="python"
    )

with replacement_column:

    st.subheader("Proposed Code")

    st.code(
        preview["replacement_code"],
        language="python"
    )


# Display highlighted code differences
st.subheader("Code Difference")

st.code(
    preview["diff"],
    language="diff"
)


# Display unique proposal fingerprint
proposal_id = preview["proposal_id"]

st.caption(
    f"Proposal ID: {proposal_id}"
)


# --------------------------------------------------
# Retrieve previously recorded decision
# --------------------------------------------------

try:

    decision = get_decision(
        selected_incident,
        proposal_id
    )

except (OSError, ValueError) as error:

    st.error(
        f"Unable to read repair decision: {error}"
    )

    st.stop()


# Display an existing repair decision
if decision is not None:

    # Display approved and applied repairs
    if decision["status"] == "applied":

        st.success(
            "Approved repair applied to an isolated source copy."
        )

        st.write(
            "Output location:",
            decision["output_location"]
        )

        st.warning(
            "Repair has not been tested or pushed to GitHub."
        )

    # Display rejected repairs
    elif decision["status"] == "rejected":

        st.error(
            "Repair proposal rejected. "
            "No source code was modified."
        )

    st.caption(
        f"Decision recorded at: {decision['decided_at']}"
    )

    # Prevent repeated approval or rejection
    st.stop()


# --------------------------------------------------
# Human approval controls
# --------------------------------------------------

st.subheader("Human Approval")

confirmed = st.checkbox(
    "I have reviewed the proposed change and understand "
    "that it has not been tested.",
    key=f"confirm_{proposal_id}"
)

approve_column, reject_column = st.columns(2)


# Approve a proposed repair
with approve_column:

    approve = st.button(
        "Approve and Apply Change",
        type="primary",
        disabled=not confirmed,
        key=f"approve_{proposal_id}"
    )


# Reject a proposed repair
with reject_column:

    reject = st.button(
        "Reject Change",
        key=f"reject_{proposal_id}"
    )


# --------------------------------------------------
# Record decision and synchronize PostgreSQL
# --------------------------------------------------

if approve or reject:

    try:

        with st.spinner(
            "Recording repair decision and synchronizing Gold..."
        ):

            decision = record_decision(
                selected_incident,
                proposal_id,
                approved=approve
            )

        # Preserve Gold synchronization result
        st.session_state["gold_sync_result"] = (
            decision["gold_synced"]
        )

        # Refresh the application
        st.rerun()

    except Exception as error:

        st.error(
            f"Unable to complete repair decision: {error}"
        )
