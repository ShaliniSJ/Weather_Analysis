import os
import requests
import pandas as pd
from dotenv import load_dotenv
from tqdm import tqdm
from datetime import datetime, timedelta

load_dotenv()
API_KEY = os.getenv("WORLD_WEATHER_KEY")

if not API_KEY:
    raise ValueError("❌ WORLD_WEATHER_KEY not found in .env file")

BASE_URL = "https://api.worldweatheronline.com/premium/v1/past-weather.ashx"

LOCATIONS = [
    "Houston,Texas,US",
    "London,UK",
    "Pune,India",
    "Chennai,India"
]

def get_file_path(city, data_dir):
    city_name = city.split(",")[0].lower().replace(" ", "_")
    return os.path.join(data_dir, f"{city_name}_wwo.parquet")

def fetch_historical_weather(city, start_date, end_date):
    params = {
        "key": API_KEY,
        "q": city,
        "format": "json",
        "date": start_date,
        "enddate": end_date,
        "tp": 24,
    }

    response = requests.get(BASE_URL, params=params)
    if response.status_code != 200:
        raise RuntimeError(f"Failed for {city}: {response.status_code} - {response.text}")

    data = response.json().get("data", {})
    records = []

    for day in data.get("weather", []):
        records.append({
            "city": city,
            "date": day.get("date"),
            "avgTempC": float(day.get("avgtempC", 0)),
            "maxtempC": float(day.get("maxtempC", 0)),
            "mintempC": float(day.get("mintempC", 0)),
            "sunHour": float(day.get("sunHour", 0)),
            "uvIndex": int(day.get("uvIndex", 0)),
            "totalSnow_cm": float(day.get("totalSnow_cm", 0)),
            "precipMM": float(day.get("hourly", [{}])[0].get("precipMM", 0)),
            "humidity": float(day.get("hourly", [{}])[0].get("humidity", 0)),
            "pressure": float(day.get("hourly", [{}])[0].get("pressure", 0)),
            "windspeedKmph": float(day.get("hourly", [{}])[0].get("windspeedKmph", 0)),
            "cloudcover": float(day.get("hourly", [{}])[0].get("cloudcover", 0)),
            "weatherDesc": day.get("hourly", [{}])[0].get("weatherDesc", [{}])[0].get("value")
        })

    return pd.DataFrame(records)

def fetch_data_incremental(city, data_dir):
    file_path = get_file_path(city, data_dir)
    today = datetime.today()
    
    existing_df = pd.DataFrame()
    start_date = today - timedelta(days=730) 
    
    if os.path.exists(file_path):
        try:
            existing_df = pd.read_parquet(file_path)
            if not existing_df.empty and "date" in existing_df.columns:
                existing_df["date"] = pd.to_datetime(existing_df["date"])
                last_date = existing_df["date"].max()
                start_date = last_date + timedelta(days=1)
                print(f" {city}: Found existing data up to {last_date.date()}. Fetching new data...")
        except Exception as e:
            print(f"Error reading {file_path}, starting fresh: {e}")
    
    if start_date.date() >= today.date():
        print(f"{city}: Data is already up to date.")
        return existing_df

    new_data_frames = []
    current_start = start_date
    
    print(f"Fetching from {current_start.date()} to {today.date()} for {city}")

    while current_start < today:
        current_end = min(current_start + timedelta(days=30), today)
        s_str = current_start.strftime("%Y-%m-%d")
        e_str = current_end.strftime("%Y-%m-%d")

        try:
            df = fetch_historical_weather(city, s_str, e_str)
            if not df.empty:
                df["date"] = pd.to_datetime(df["date"])
                new_data_frames.append(df)
        except Exception as e:
            print(f"Skipping {s_str}-{e_str}: {e}")

        current_start = current_end + timedelta(days=1)

    if new_data_frames:
        new_df = pd.concat(new_data_frames, ignore_index=True)
        final_df = pd.concat([existing_df, new_df], ignore_index=True).drop_duplicates(subset=["city", "date"]).sort_values("date")
        
        final_df.to_parquet(file_path, index=False)
        print(f"Updated: {file_path} (Added {len(new_df)} records)")
        return final_df
    
    return existing_df

if __name__ == "__main__":
    project_root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    data_dir = os.path.join(project_root, "data")
    os.makedirs(data_dir, exist_ok=True)

    for city in tqdm(LOCATIONS, desc="Processing cities"):
        try:
            fetch_data_incremental(city, data_dir)
        except Exception as e:
            print(f"Critical error for {city}: {e}")

    print("\Ingestion complete!")