import os
import pandas as pd
import glob

def trim_last_day():
    project_root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    data_dir = os.path.join(project_root, "data")
    
    parquet_files = glob.glob(os.path.join(data_dir, "*.parquet"))
    
    if not parquet_files:
        print(f"No parquet files found in {data_dir}")
        return

    for file_path in parquet_files:
        df = pd.read_parquet(file_path)
        if df.empty:
            continue
            
        df['date'] = pd.to_datetime(df['date'])
        max_date = df['date'].max()
        
        print(f"File: {os.path.basename(file_path)}")
        print(f"  Current max date: {max_date.date()}")
        
        trimmed_df = df[df['date'] < max_date]
        new_max = trimmed_df['date'].max()
        
        trimmed_df.to_parquet(file_path, index=False)
        print(f" Removed records for {max_date.date()}. New max date: {new_max.date()}")

if __name__ == "__main__":
    trim_last_day()
