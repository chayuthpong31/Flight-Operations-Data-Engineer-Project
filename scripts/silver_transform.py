import json
import pandas as pd
from pathlib import Path

def run_silver_transform(**context):
    '''
    Document ==> https://openskynetwork.github.io/opensky-api/rest.html
    '''
    execution_date = context["ds_nodash"]

    bronze_file = context["ti"].xcom_pull(key="bronze_file", task_ids="bronze_ingest")

    if not bronze_file:
        raise ValueError("Bronze file path not found in XCom")

    silver_path = Path("/opt/airflow/data/silver")

    # Read data from bronze file
    with open(bronze_file, "r") as f:
        raw = json.load(f)

    columns = ["icao24","callsign","origin_country","time_position","last_contact","longitude",
               "latitude","baro_altitude","on_ground","velocity","true_track","vertical_rate",
               "sensors","geo_altitude","squawk","spi","position_source"]
    
    df_raw = pd.DataFrame(raw["states"], columns=columns)

    # Select important columns
    df = df_raw[["icao24", "origin_country", "velocity", "geo_altitude"]]

    output_file = silver_path / f"flights_silver_{execution_date}.csv"
    df.to_csv(output_file, index=False)

    context["ti"].xcom_push(key="silver_file", value=str(output_file))