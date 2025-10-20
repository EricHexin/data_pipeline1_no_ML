from prefect import flow, task
import requests
import pandas as pd
from sqlalchemy import create_engine
from datetime import datetime

# --- Step 1: Extract ---
@task(retries=2, retry_delay_seconds=60)
def extract():
    url = "https://api.weatherapi.com/v1/current.json"
    params = {"key": "49dc315322be42afaea224850251910", "q": "Brisbane"}
    response = requests.get(url, params=params)
    response.raise_for_status()
    # data = response.json()
    # print(data)
    return response.json()

# --- Step 2: Transform ---
@task
def transform(data):
    # flatten semi-structured JSON data, such as nested dictionaries or lists of dictionaries, into a flat DataFrame
    df = pd.json_normalize(data)
    df = df[[
        "location.name", "location.country",
        "current.temp_c", "current.humidity","current.precip_mm",
        "current.last_updated"
    ]]
    df.rename(columns={
        "location.name": "city",
        "location.country": "country",
        "current.temp_c": "temperature_c",
        "current.humidity": "humidity",
        "current.precip_mm": "precipitation_mm",
        "current.last_updated": "timestamp"
    }, inplace=True)
    df["load_time"] = datetime.now()
    return df

# --- Step 3: Load ---
@task
def load(df):
    engine = create_engine("sqlite:///weather.db")  # or PostgreSQL
    df.to_sql("weather_data", engine, if_exists="append", index=False)
    print(f"Loaded {len(df)} rows into database.")

# --- Step 4: Flow (Orchestration) ---
@flow(name="Weather ETL Flow")
def weather_etl():
    print("Starting weather ETL pipeline...")
    data = extract()
    df = transform(data)
    load(df)
    print("Pipeline completed successfully!")

if __name__ == "__main__":
    weather_etl()
