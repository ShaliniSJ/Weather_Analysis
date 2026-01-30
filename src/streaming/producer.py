import time
import json
import pandas as pd
import sys
import os
import glob
import logging

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(message)s')
logger = logging.getLogger("StreamProducer")

def run_multi_producer(data_dir, delay=0.1):
    files = glob.glob(os.path.join(data_dir, "*_wwo.parquet"))
    
    if not files:
        logger.error("No *_wwo.parquet files found. Run ingestion first!")
        return

    logger.info(f"Loading and merging {len(files)} city files...")
    
    all_dfs = []
    for f in files:
        df = pd.read_parquet(f)
        all_dfs.append(df)
    
    combined_df = pd.concat(all_dfs, ignore_index=True)
    
    combined_df['date'] = pd.to_datetime(combined_df['date'])
    combined_df = combined_df.sort_values(['date', 'city'])
    
    logger.info(f"Starting interleaved stream for {len(combined_df)} records...")
    
    try:
        for _, row in combined_df.iterrows():
            record = row.to_dict()
            record['city_short'] = record['city'].split(',')[0]
            
            if hasattr(record['date'], 'isoformat'):
                record['date'] = record['date'].isoformat()
            
            sys.stdout.write(json.dumps(record) + "\n")
            sys.stdout.flush()
            
            time.sleep(delay)
            
    except KeyboardInterrupt:
        logger.info("Stream stopped by user.")
    except Exception as e:
        logger.error(f"Stream error: {e}")

if __name__ == "__main__":
    project_root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    data_dir = os.path.join(project_root, "data")
    
    run_multi_producer(data_dir, delay=0.05)
