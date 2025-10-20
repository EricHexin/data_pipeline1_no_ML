from prefect import flow, task
import requests
import pandas as pd
from sqlalchemy import create_engine
from datetime import datetime


url = "https://api.weatherapi.com/v1/current.json"
params = {"key": "49dc315322be42afaea224850251910", "q": "Brisbane"}
response = requests.get(url, params=params)
response.raise_for_status()
data = response.json()
print(data)


# --- Step 2: Transform ---

# flatten semi-structured JSON data into a flat DataFrame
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
print(df)


engine = create_engine("sqlite:///weather.db")  # or PostgreSQL
df.to_sql("weather_data", engine, if_exists="append", index=False)
print(f"✅ Loaded {len(df)} rows into database.")