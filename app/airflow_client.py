import os
import requests


AIRFLOW_URL = "http://127.0.0.1:8080"
DAG_ID = "apexops_investigation"


# Authenticate with Airflow
def get_airflow_token():

    username = os.getenv("AIRFLOW_USERNAME")
    password = os.getenv("AIRFLOW_PASSWORD")

    if not username or not password:
        raise RuntimeError("Airflow credentials are missing")

    response = requests.post(
        f"{AIRFLOW_URL}/auth/token",
        json={
            "username": username,
            "password": password
        },
        timeout=10
    )

    response.raise_for_status()

    return response.json()["access_token"]


# Trigger the ApexOps investigation DAG
def trigger_investigation(incident_id):

    token = get_airflow_token()

    response = requests.post(
        f"{AIRFLOW_URL}/api/v2/dags/{DAG_ID}/dagRuns",
        headers={
            "Authorization": f"Bearer {token}"
        },
        json={
            "dag_run_id": f"apexops__{incident_id}",
            "logical_date": None,
            "conf": {
                "incident_id": incident_id
            }
        },
        timeout=10
    )

    response.raise_for_status()

    return response.json()["dag_run_id"]