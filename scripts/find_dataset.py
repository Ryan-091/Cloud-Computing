#!/usr/bin/env python3
"""
Dataset Finder Script
Helps locate weather dataset CSV files in the project directory.
"""

import os
from pathlib import Path


def find_datasets(base_path=".", max_results=10):
    """
    Find all CSV files in the project directory.
    
    Args:
        base_path: Base directory to search
        max_results: Maximum number of results to return
    
    Returns:
        List of found CSV file paths
    """
    csv_files = []
    base = Path(base_path)
    
    # Common dataset names to prioritize
    priority_names = [
        "weather.csv",
        "weatherHistory.csv",
        "weather_history.csv",
        "weatherdata.csv",
        "weather_data.csv"
    ]
    
    # Search for CSV files
    for csv_file in base.rglob("*.csv"):
        csv_files.append(str(csv_file))
    
    # Sort by priority names first, then by size (larger files more likely to be datasets)
    def sort_key(path):
        filename = Path(path).name.lower()
        priority = 999
        for i, name in enumerate(priority_names):
            if name.lower() in filename:
                priority = i
                break
        
        try:
            size = os.path.getsize(path)
        except:
            size = 0
        
        return (priority, -size)  # Negative size for descending order
    
    csv_files.sort(key=sort_key)
    
    return csv_files[:max_results]


def main():
    print("=" * 60)
    print("Weather Dataset Finder")
    print("=" * 60)
    print("\nSearching for CSV files...\n")
    
    datasets = find_datasets()
    
    if not datasets:
        print("X No CSV files found in the current directory.")
        print("\nPlease ensure your weather dataset CSV file is:")
        print("  1. In the project directory or subdirectories")
        print("  2. Has a .csv extension")
        print("  3. Or specify the path manually when running the pipeline")
        print("\nRecommended location: data/weather.csv")
        return
    
    print(f"[OK] Found {len(datasets)} CSV file(s):\n")
    
    for i, dataset in enumerate(datasets, 1):
        file_size = os.path.getsize(dataset) / (1024 * 1024)  # Size in MB
        print(f"{i}. {dataset}")
        print(f"   Size: {file_size:.2f} MB")
        print()
    
    if len(datasets) == 1:
        print(f"[OK] Using dataset: {datasets[0]}")
        print(f"\nTo run the pipeline with this dataset:")
        print(f"  python scripts/run_full_pipeline.py --input {datasets[0]}")
    else:
        print("Multiple CSV files found. Use --input to specify which one:")
        print(f"  python scripts/run_full_pipeline.py --input <path_to_csv>")


if __name__ == '__main__':
    main()

