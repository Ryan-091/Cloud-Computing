#!/usr/bin/env python3
"""
Weather Data Download Script
Downloads weather datasets from Kaggle or generates sample data for testing.
"""

import os
import sys
import argparse
import requests
import pandas as pd
from pathlib import Path


def download_kaggle_dataset(dataset_name, output_path):
    """
    Download dataset from Kaggle using Kaggle API.
    Requires kaggle.json in ~/.kaggle/ directory.
    """
    try:
        from kaggle.api.kaggle_api_extended import KaggleApi
        
        print(f"Downloading dataset: {dataset_name}")
        api = KaggleApi()
        api.authenticate()
        
        # Download dataset
        api.dataset_download_files(dataset_name, path=output_path, unzip=True)
        print(f"Dataset downloaded successfully to {output_path}")
        return True
    except ImportError:
        print("Kaggle API not installed. Install with: pip install kaggle")
        return False
    except Exception as e:
        print(f"Error downloading from Kaggle: {e}")
        return False


def generate_sample_weather_data(output_path, num_records=10000):
    """
    Generate sample weather data for testing if real dataset is not available.
    """
    import numpy as np
    from datetime import datetime, timedelta
    
    print(f"Generating sample weather data ({num_records} records)...")
    
    # Generate date range
    start_date = datetime(2020, 1, 1)
    dates = [start_date + timedelta(days=x) for x in range(num_records)]
    
    # Generate sample weather data
    np.random.seed(42)
    data = {
        'Formatted Date': [d.strftime('%Y-%m-%d %H:%M:%S') for d in dates],
        'Summary': np.random.choice(
            ['Partly Cloudy', 'Mostly Cloudy', 'Clear', 'Overcast', 'Rain', 'Foggy'],
            num_records
        ),
        'Precip Type': np.random.choice(['rain', 'snow', None], num_records, p=[0.4, 0.2, 0.4]),
        'Temperature (C)': np.random.normal(15, 10, num_records),
        'Apparent Temperature (C)': np.random.normal(15, 10, num_records),
        'Humidity': np.random.uniform(0, 1, num_records),
        'Wind Speed (km/h)': np.random.uniform(0, 50, num_records),
        'Wind Bearing (degrees)': np.random.uniform(0, 360, num_records),
        'Visibility (km)': np.random.uniform(0, 20, num_records),
        'Loud Cover': np.random.uniform(0, 1, num_records),
        'Pressure (millibars)': np.random.uniform(980, 1050, num_records),
        'Daily Summary': ['Clear throughout the day.'] * num_records
    }
    
    df = pd.DataFrame(data)
    
    # Save to CSV
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    df.to_csv(output_path, index=False)
    print(f"Sample weather data saved to {output_path}")
    return True


def download_noaa_sample(output_path):
    """
    Download sample NOAA data (requires API key for full access).
    For demo purposes, generates sample NOAA-formatted data.
    """
    print("Generating NOAA-formatted sample data...")
    return generate_sample_weather_data(output_path, num_records=50000)


def main():
    parser = argparse.ArgumentParser(description='Download weather dataset')
    parser.add_argument('--source', choices=['kaggle', 'noaa', 'sample'],
                       default='sample', help='Data source')
    parser.add_argument('--dataset', type=str,
                       default='budincsevity/szeged-weather',
                       help='Kaggle dataset name (e.g., user/dataset)')
    parser.add_argument('--output', type=str,
                       default='data/weather.csv',
                       help='Output file path')
    parser.add_argument('--records', type=int, default=10000,
                       help='Number of records for sample data')
    
    args = parser.parse_args()
    
    # Create output directory
    output_dir = os.path.dirname(args.output)
    if output_dir:
        os.makedirs(output_dir, exist_ok=True)
    
    success = False
    
    if args.source == 'kaggle':
        # Try to download from Kaggle
        success = download_kaggle_dataset(args.dataset, output_dir)
        if not success:
            print("Falling back to sample data generation...")
            success = generate_sample_weather_data(args.output, args.records)
    
    elif args.source == 'noaa':
        success = download_noaa_sample(args.output)
    
    else:  # sample
        success = generate_sample_weather_data(args.output, args.records)
    
    if success:
        print(f"\n✓ Weather data available at: {args.output}")
        print(f"File size: {os.path.getsize(args.output) / (1024*1024):.2f} MB")
    else:
        print("✗ Failed to download/generate weather data")
        sys.exit(1)


if __name__ == '__main__':
    main()

