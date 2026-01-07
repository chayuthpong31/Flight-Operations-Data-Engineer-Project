import requests
import json
from datetime import datetime, timezone
from pathlib import Path
from airflow.operators.python import get_current_context
from airflow.exceptions import AirflowFailException

URL = "https://opensky-network.org/api/states/all"

def run_bronze_ingestion():
    context = get_current_context()
    ti = context["ti"]

    try:
        response = requests.get(URL, timeout=30)

        if response.status_code != 200:
            raise AirflowFailException(
                f"OpenSky API failed with status {response.status_code}"
            )

        data = response.json()

    except requests.RequestException as e:
        raise AirflowFailException(f"Request error: {e}")

    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
    path = Path(f"/opt/airflow/data/bronze/flights_{timestamp}.json")
    path.parent.mkdir(parents=True, exist_ok=True)

    with open(path, "w") as f:
        json.dump(data, f)

    ti.xcom_push(key="bronze_file", value=str(path))
