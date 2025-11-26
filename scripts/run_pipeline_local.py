#!/usr/bin/env python3
"""
Local Pipeline Runner (No Spark Required)
Runs the pipeline using Pandas for local processing and MongoDB export.
"""

import os
import sys
import argparse
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from pathlib import Path

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))

try:
    from src.database.mongodb_client import MongoDBClient
    MONGODB_AVAILABLE = True
except ImportError:
    print("[WARNING] MongoDB client not available. Install with: pip install pymongo dnspython")
    MONGODB_AVAILABLE = False


def preprocess_data(input_path, output_path):
    """Preprocess weather data using Pandas."""
    print("\n" + "="*60)
    print("Step 1: Data Preprocessing")
    print("="*60)
    
    print(f"Loading data from: {input_path}")
    df = pd.read_csv(input_path)
    print(f"Loaded {len(df):,} records")
    
    # Clean column names
    df.columns = df.columns.str.replace(" ", "_").str.replace("(", "").str.replace(")", "").str.lower()
    
    # Handle missing values
    print("Handling missing values...")
    numeric_cols = df.select_dtypes(include=[np.number]).columns
    for col in numeric_cols:
        df[col] = df[col].fillna(df[col].median() if df[col].median() is not None else 0)
    
    string_cols = df.select_dtypes(include=['object']).columns
    for col in string_cols:
        if 'precip' in col.lower():
            df[col] = df[col].fillna('none')
        else:
            df[col] = df[col].fillna('Unknown')
    
    # Convert timestamp if exists
    timestamp_cols = [c for c in df.columns if 'date' in c.lower() or 'time' in c.lower()]
    if timestamp_cols:
        timestamp_col = timestamp_cols[0]
        df['timestamp'] = pd.to_datetime(df[timestamp_col], errors='coerce')
        df['year'] = df['timestamp'].dt.year
        df['month'] = df['timestamp'].dt.month
        df['day'] = df['timestamp'].dt.day
        df['date'] = df['timestamp'].dt.date
    
    # Remove duplicates
    initial_count = len(df)
    df = df.drop_duplicates()
    removed = initial_count - len(df)
    if removed > 0:
        print(f"Removed {removed:,} duplicate records")
    
    # Filter invalid data
    if 'temperature_c' in df.columns:
        df = df[(df['temperature_c'] >= -50) & (df['temperature_c'] <= 60)]
    
    if 'humidity' in df.columns:
        df = df[(df['humidity'] >= 0) & (df['humidity'] <= 1)]
    
    # Round numeric columns
    for col in numeric_cols:
        if col not in ['year', 'month', 'day']:
            df[col] = df[col].round(2)
    
    # Save processed data
    os.makedirs(output_path, exist_ok=True)
    df.to_parquet(f"{output_path}/processed_data.parquet", compression='snappy', index=False)
    df.to_csv(f"{output_path}/processed_data.csv", index=False)
    
    print(f"[OK] Preprocessing complete. Saved {len(df):,} records to {output_path}")
    return df


def run_analytics(df, output_path, mongodb_conn=None):
    """Run analytics on processed data."""
    print("\n" + "="*60)
    print("Step 2: Batch Analytics")
    print("="*60)
    
    results = {}
    
    # Basic statistics
    if 'temperature_c' in df.columns:
        temp_stats = {
            'min_temp': float(df['temperature_c'].min()),
            'max_temp': float(df['temperature_c'].max()),
            'mean_temp': float(df['temperature_c'].mean()),
            'std_temp': float(df['temperature_c'].std()),
            'count': int(len(df))
        }
        results['temperature'] = temp_stats
        print("\nTemperature Statistics:")
        print(f"  Min: {temp_stats['min_temp']:.2f}°C")
        print(f"  Max: {temp_stats['max_temp']:.2f}°C")
        print(f"  Mean: {temp_stats['mean_temp']:.2f}°C")
        print(f"  StdDev: {temp_stats['std_temp']:.2f}°C")
    
    if 'humidity' in df.columns:
        hum_stats = {
            'min_humidity': float(df['humidity'].min()),
            'max_humidity': float(df['humidity'].max()),
            'mean_humidity': float(df['humidity'].mean()),
            'std_humidity': float(df['humidity'].std())
        }
        results['humidity'] = hum_stats
        print("\nHumidity Statistics:")
        print(f"  Min: {hum_stats['min_humidity']:.3f}")
        print(f"  Max: {hum_stats['max_humidity']:.3f}")
        print(f"  Mean: {hum_stats['mean_humidity']:.3f}")
    
    # Temporal analysis
    if 'year' in df.columns and 'month' in df.columns:
        monthly_avg = df.groupby(['year', 'month'])['temperature_c'].agg(['mean', 'count']).reset_index()
        results['monthly_averages'] = monthly_avg.to_dict('records')
        print("\nMonthly Averages (sample):")
        print(monthly_avg.head(10).to_string())
    
    # Save results
    os.makedirs(output_path, exist_ok=True)
    summary_df = pd.DataFrame([results])
    summary_df.to_json(f"{output_path}/analytics_summary.json", indent=2, orient='records')
    summary_df.to_csv(f"{output_path}/analytics_summary.csv", index=False)
    
    # Export to MongoDB
    if mongodb_conn and MONGODB_AVAILABLE:
        try:
            mongodb = MongoDBClient(mongodb_conn, "weather_analytics")
            for stat_type, stats in results.items():
                if isinstance(stats, dict):
                    mongodb.upsert_statistics('weather_statistics', stat_type, stats)
            mongodb.close()
            print("\n[OK] Analytics exported to MongoDB")
        except Exception as e:
            print(f"\n[WARNING] Could not export to MongoDB: {e}")
    
    print(f"\n[OK] Analytics complete. Results saved to {output_path}")
    return results


def export_to_mongodb(df, mongodb_conn, collection_name="weather_data", sample_size=1000):
    """Export data to MongoDB (sample if large)."""
    print("\n" + "="*60)
    print("Step 3: Exporting to MongoDB")
    print("="*60)
    
    if not mongodb_conn or not MONGODB_AVAILABLE:
        print("[SKIP] MongoDB not available or not configured")
        return
    
    try:
        mongodb = MongoDBClient(mongodb_conn, "weather_analytics")
        
        # If dataset is large, export sample
        if len(df) > sample_size:
            print(f"Dataset is large ({len(df):,} records). Exporting sample of {sample_size} records...")
            df_sample = df.sample(n=min(sample_size, len(df)), random_state=42)
        else:
            df_sample = df
        
        # Convert to records and handle date types
        records = df_sample.to_dict('records')
        
        # Convert date objects to strings for MongoDB
        for record in records:
            for key, value in record.items():
                if hasattr(value, 'isoformat'):  # datetime.date or datetime.datetime
                    record[key] = value.isoformat()
                elif hasattr(value, 'timestamp'):  # pandas Timestamp
                    record[key] = value.isoformat()
        
        # Insert in batches
        batch_size = 500
        inserted = 0
        for i in range(0, len(records), batch_size):
            batch = records[i:i+batch_size]
            mongodb.insert_analytics_results(collection_name, batch)
            inserted += len(batch)
            print(f"  Inserted {inserted}/{len(records)} records...")
        
        mongodb.close()
        print(f"[OK] Exported {inserted} records to MongoDB collection: {collection_name}")
        
    except Exception as e:
        print(f"[ERROR] Failed to export to MongoDB: {e}")
        import traceback
        traceback.print_exc()


def main():
    parser = argparse.ArgumentParser(description='Run weather data pipeline (local, no Spark)')
    parser.add_argument('--input', type=str, default='data/weather.csv',
                       help='Input dataset path')
    parser.add_argument('--output-dir', type=str, default='data',
                       help='Output directory')
    parser.add_argument('--results-dir', type=str, default='results',
                       help='Results directory')
    parser.add_argument('--mongodb', type=str,
                       default='mongodb+srv://Cloud:cloud09@cluster0.rgpbs3r.mongodb.net/?appName=Cluster0',
                       help='MongoDB connection string')
    parser.add_argument('--skip-mongodb', action='store_true',
                       help='Skip MongoDB export')
    
    args = parser.parse_args()
    
    print("="*60)
    print("Weather Data Pipeline (Local Mode)")
    print("="*60)
    
    # Check input file
    if not os.path.exists(args.input):
        print(f"[ERROR] Input file not found: {args.input}")
        sys.exit(1)
    
    processed_path = f"{args.output_dir}/processed"
    results_path = f"{args.results_dir}/analytics"
    
    # Step 1: Preprocessing
    df = preprocess_data(args.input, processed_path)
    
    # Step 2: Analytics
    results = run_analytics(df, results_path, args.mongodb if not args.skip_mongodb else None)
    
    # Step 3: Export to MongoDB
    if not args.skip_mongodb:
        export_to_mongodb(df, args.mongodb)
    
    print("\n" + "="*60)
    print("PIPELINE COMPLETE")
    print("="*60)
    print(f"\nResults saved to:")
    print(f"  - Processed data: {processed_path}/processed_data.parquet")
    print(f"  - Analytics: {results_path}/analytics_summary.json")
    if not args.skip_mongodb:
        print(f"  - MongoDB: weather_analytics database")
    print()


if __name__ == '__main__':
    main()

