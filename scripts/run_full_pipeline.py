#!/usr/bin/env python3
"""
Complete Pipeline Runner
Runs the entire weather data pipeline with MongoDB integration.
"""

import os
import sys
import argparse
import subprocess
from pathlib import Path


def run_command(cmd, description):
    """Run a shell command and handle errors."""
    print(f"\n{'='*60}")
    print(f"{description}")
    print(f"{'='*60}")
    print(f"Running: {cmd}\n")
    
    result = subprocess.run(cmd, shell=True, capture_output=False)
    
    if result.returncode != 0:
        print(f"[ERROR] {description} failed")
        return False
    
        print(f"[OK] {description} completed successfully")
    return True


def find_dataset(base_path="."):
    """Find weather dataset in common locations."""
    search_paths = [
        "data/weather.csv",
        "weather.csv",
        "weatherHistory.csv",
        "data/weatherHistory.csv",
        "*.csv"
    ]
    
    for path in search_paths:
        full_path = Path(base_path) / path
        if "*" in path:
            # Glob search
            csv_files = list(Path(base_path).rglob("*.csv"))
            if csv_files:
                return str(csv_files[0])
        elif full_path.exists():
            return str(full_path)
    
    return None


def main():
    parser = argparse.ArgumentParser(description='Run complete weather data pipeline')
    parser.add_argument('--input', type=str, default=None,
                       help='Input dataset path (auto-detected if not provided)')
    parser.add_argument('--output-dir', type=str, default='data',
                       help='Output directory for processed data')
    parser.add_argument('--results-dir', type=str, default='results',
                       help='Results directory')
    parser.add_argument('--mongodb', type=str,
                       default='mongodb+srv://Cloud:cloud09@cluster0.rgpbs3r.mongodb.net/?appName=Cluster0',
                       help='MongoDB connection string')
    parser.add_argument('--spark-master', type=str, default='local[*]',
                       help='Spark master URL')
    parser.add_argument('--skip-preprocess', action='store_true',
                       help='Skip preprocessing step')
    parser.add_argument('--skip-analytics', action='store_true',
                       help='Skip analytics step')
    parser.add_argument('--skip-ml', action='store_true',
                       help='Skip ML model training')
    parser.add_argument('--skip-mongodb', action='store_true',
                       help='Skip MongoDB export')
    
    args = parser.parse_args()
    
    # Find dataset
    if args.input:
        dataset_path = args.input
    else:
        print("Searching for dataset...")
        dataset_path = find_dataset()
        if not dataset_path:
            print("[ERROR] No dataset found. Please specify --input or place CSV file in data/")
            sys.exit(1)
    
    print(f"[OK] Found dataset: {dataset_path}")
    
    # Create directories
    os.makedirs(args.output_dir, exist_ok=True)
    os.makedirs(args.results_dir, exist_ok=True)
    os.makedirs(f"{args.results_dir}/analytics", exist_ok=True)
    os.makedirs(f"{args.results_dir}/models", exist_ok=True)
    
    processed_path = f"{args.output_dir}/processed"
    
    # Step 1: Preprocessing
    if not args.skip_preprocess:
        cmd = (
            f"spark-submit --master {args.spark_master} "
            f"src/preprocessing/data_preprocessing.py "
            f"--input {dataset_path} "
            f"--output {processed_path} "
            f"--format csv "
            f"--output-format parquet"
        )
        
        if not run_command(cmd, "Step 1: Data Preprocessing"):
            print("Pipeline stopped due to preprocessing error")
            sys.exit(1)
    
    # Step 2: Analytics
    if not args.skip_analytics:
        mongodb_arg = f"--mongodb {args.mongodb}" if not args.skip_mongodb else ""
        
        cmd = (
            f"spark-submit --master {args.spark_master} "
            f"src/spark/batch_analytics.py "
            f"--input {processed_path} "
            f"--output {args.results_dir}/analytics "
            f"--format parquet "
            f"{mongodb_arg}"
        )
        
        if not run_command(cmd, "Step 2: Batch Analytics"):
            print("Warning: Analytics step had errors, continuing...")
    
    # Step 3: ML Model Training
    if not args.skip_ml:
        mongodb_arg = f"--mongodb {args.mongodb}" if not args.skip_mongodb else ""
        
        cmd = (
            f"spark-submit --master {args.spark_master} "
            f"--packages org.apache.spark:spark-mllib_2.12:3.5.0 "
            f"src/ml/weather_prediction.py "
            f"--input {processed_path} "
            f"--output {args.results_dir}/models "
            f"--format parquet "
            f"--model all "
            f"{mongodb_arg}"
        )
        
        if not run_command(cmd, "Step 3: ML Model Training"):
            print("Warning: ML training had errors, continuing...")
    
    # Step 4: Export to MongoDB (if not already done in previous steps)
    if not args.skip_mongodb:
        print("\n" + "="*60)
        print("Step 4: Exporting Results to MongoDB")
        print("="*60)
        
        # Export full processed dataset
        cmd = (
            f"spark-submit --master {args.spark_master} "
            f"src/database/mongodb_exporter.py "
            f"--input {processed_path} "
            f"--collection weather_data "
            f"--format parquet "
            f"--connection-string {args.mongodb} "
            f"--mode full"
        )
        
        run_command(cmd, "Exporting processed data to MongoDB")
        
        # Export summary statistics
        cmd = (
            f"spark-submit --master {args.spark_master} "
            f"src/database/mongodb_exporter.py "
            f"--input {processed_path} "
            f"--collection weather_statistics "
            f"--format parquet "
            f"--connection-string {args.mongodb} "
            f"--mode summary"
        )
        
        run_command(cmd, "Exporting statistics to MongoDB")
    
    print("\n" + "="*60)
    print("PIPELINE COMPLETE")
    print("="*60)
    print(f"\nResults saved to:")
    print(f"  - Processed data: {processed_path}")
    print(f"  - Analytics: {args.results_dir}/analytics")
    print(f"  - Models: {args.results_dir}/models")
    if not args.skip_mongodb:
        print(f"  - MongoDB: weather_analytics database")
    print()


if __name__ == '__main__':
    main()

