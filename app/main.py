import streamlit as st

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

# Basic input validation
if submitted:

    if not repo_url.strip():
        st.error("Please enter a GitHub repository URL.")

    elif log_file is None:
        st.error("Please upload a pipeline log file.")

    elif log_file.size == 0:
        st.error("The uploaded log file is empty.")

    else:
        st.success("Required inputs received.")
        st.info("Investigation processing is not connected yet.")
        st.write("Repository:", repo_url)
        st.write("Commit SHA:", commit_sha or "Not provided")
        st.write("Log file:", log_file.name)
        st.write("File size:", log_file.size, "bytes")