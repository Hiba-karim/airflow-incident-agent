import os
from urllib.parse import quote 

import requests
from dotenv import load_dotenv

load_dotenv()
BASE_URL = "http://localhost:8080"
USER= os.getenv("AIRFLOW_USER", "airflow")
PASSWORD = os.getenv("AIRFLOW_PASSWORD", "airflow")



def get_token() -> str:
    """Authenticate with Airflow and return an access token."""

    # Send login credentials to Airflow's authentication endpoint
    response = requests.post(
            url = f"{BASE_URL}/auth/token",
            json = {
                "username" : USER,
                "password" : PASSWORD
                },
                timeout = 10
        )
    response.raise_for_status()# Raise an exception if the request fails

    data = response.json()
    token = data["access_token"]

    # Return the token for use in authenticated API requests
    return token




def _get_all_pages(url: str, headers: dict, key: str) -> list:
    """Fetch every page of a paginated Airflow list endpoint."""

    limit = 100
    offset = 0
    results = []

    while True:
        response = requests.get(
            url,
            headers=headers,
            params={"limit": limit, "offset": offset},
            timeout=10
        )

        response.raise_for_status()
        data = response.json()

        page = data[key]
        results.extend(page)

        if not page:
            break

        offset += len(page)

        if offset >= data["total_entries"]:
            break

    return results




def get_task_states(dag_id: str) -> dict:
    """Return {normalized_run_id: {task_id: state}} for every run of a DAG."""

    token = get_token()

    headers = {
        "Authorization": "Bearer " + token
    }

    #Retrieving all DAG runs using pagination
    url = f"{BASE_URL}/api/v2/dags/{dag_id}/dagRuns"

    dag_runs_list = _get_all_pages(url, headers, "dag_runs")

    # Retrieving task instances for every DAG run
    result = {}

    for dag_run in dag_runs_list:
        run_id = dag_run["dag_run_id"]

        # Preparing run ID for log matching and API URL
        normalized_run_id = run_id.replace(":", "")
        encoded_run_id = quote(run_id, safe="")

        # Retrieving all task instances for this DAG run
        task_url = (
            f"{BASE_URL}/api/v2/dags/{dag_id}/dagRuns/"
            f"{encoded_run_id}/taskInstances"
        )

        task_instances_list = _get_all_pages(
            task_url, headers, "task_instances"
        )

        # Initialize the dictionary for this DAG run
        result[normalized_run_id] = {}

        # Store each task's state
        for task in task_instances_list:
            task_id = task["task_id"]
            state = task["state"]

            result[normalized_run_id][task_id] = state

    return result

if __name__=="__main__":
    print(get_task_states("hello_failure"))
