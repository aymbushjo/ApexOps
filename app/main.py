import streamlit as st
import requests

from app.incident import create_incident
from app.airflow_client import trigger_investigation


# Configure the application
st.set_page_config(
    page_title="ApexOps",
    page_icon="⚙️",
    layout="wide"
)


# Application heading
st.title("ApexOps")
st.caption("AI-Powered Pipeline Diagnostics and Repair Validation")

st.divider()

st.subheader("New Investigation")


# Collect incident information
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
        st.error("Please upload a pipeline log file.")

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
            st.success("Incident created successfully!")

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

                with st.spinner("Triggering investigation..."):

                    dag_run_id = trigger_investigation(
                        incident["incident_id"]
                    )

                st.divider()

                st.subheader("Investigation Details")

                st.success(
                    "Airflow investigation triggered successfully!"
                )

                st.write(
                    "DAG Run ID:",
                    dag_run_id
                )

                st.info(
                    "Airflow has accepted the investigation. "
                    "Monitor the workflow in the Airflow dashboard."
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
                    "but the Airflow trigger could not be confirmed. "
                    "Check Airflow before retrying."
                )

                st.caption(f"Error: {error}")

        # Handle invalid user inputs
        except ValueError as error:
            st.error(str(error))

        # Handle file storage errors
        except OSError:
            st.error("Unable to store incident evidence.")