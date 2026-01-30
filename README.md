# Advanced Weather Pipeline

## Project Overview
This project compares weather trends across global cities (Houston, London, Pune, Chennai) using a modern data engineering approach. It features robust data ingestion from World Weather Online, stream simulation, and insight generation.

## Architecture
- **Ingestion**: Incremental fetching script (`fetch_data.py`) using World Weather Online API.
- **Storage**: Apache Parquet for efficient storage.
- **Streaming**: A Producer-Consumer model simulating real-time weather feeds.
- **Analysis**: Jupyter Notebooks for visualization (to be added).

## Setup
1. **Install Dependencies**:
   ```bash
   uv venv
   source .venv/bin/activate
   uv pip install .
   ```

2. **Configure API Keys**: Ensure `.env` contains your `WORLD_WEATHER_KEY`.

## Usage

### 1. Data Ingestion
Fetch historical weather data (2 Years) for all cities. This script is incremental (only fetches new data on subsequent runs).
```bash
python -m src.ingestion.fetch_data
```

### 2. Streaming Simulation (All Cities)
Stream historical data as if it were happening live, calculating 5-day averages and trends.
```bash
python -m src.streaming.producer | python -m src.streaming.consumer
```

### 3. City-Specific Streaming
Use `grep` to filter the stream for a specific city. You can run these in separate terminal tabs to monitor multiple cities at once.

**Houston Only:**
```bash
python -m src.streaming.producer | grep "Houston" | python -m src.streaming.consumer
```

### 4. Airflow Orchestration (Optional)
To schedule the pipeline daily using Apache Airflow:

1. **Initialize & Start Airflow**:
   ```bash
   export AIRFLOW_HOME=$(pwd)/airflow && airflow standalone
   ```

2. **Access UI**:
   - Open `http://localhost:8080`.
   - Log in using the **username** (usually `admin`) and **password** printed in the terminal output.
   - Enable the `weather_ingestion_pipeline` DAG.

## Directory Structure
- `src/ingestion`: Data fetching scripts.
- `src/streaming`: Real-time simulation (Producer/Consumer).
- `data/`: Local storage for Parquet files.
