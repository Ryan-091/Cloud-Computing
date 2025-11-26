"""
Data Ingestion Module
Handles loading weather data from various sources (HDFS, S3, GCS, local).
"""

import argparse
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, TimestampType, IntegerType
)


def create_spark_session(app_name="WeatherDataIngestion"):
    """Create and configure Spark session."""
    spark = SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .getOrCreate()
    
    # Set log level to reduce verbosity
    spark.sparkContext.setLogLevel("WARN")
    
    return spark


def get_weather_schema():
    """Define schema for weather data."""
    return StructType([
        StructField("Formatted Date", StringType(), True),
        StructField("Summary", StringType(), True),
        StructField("Precip Type", StringType(), True),
        StructField("Temperature (C)", DoubleType(), True),
        StructField("Apparent Temperature (C)", DoubleType(), True),
        StructField("Humidity", DoubleType(), True),
        StructField("Wind Speed (km/h)", DoubleType(), True),
        StructField("Wind Bearing (degrees)", DoubleType(), True),
        StructField("Visibility (km)", DoubleType(), True),
        StructField("Loud Cover", DoubleType(), True),
        StructField("Pressure (millibars)", DoubleType(), True),
        StructField("Daily Summary", StringType(), True),
    ])


def load_weather_data(spark, input_path, file_format="csv"):
    """
    Load weather data from various sources.
    
    Args:
        spark: SparkSession
        input_path: Path to input data (can be HDFS, S3, GCS, or local)
        file_format: File format (csv, parquet, json)
    
    Returns:
        DataFrame with weather data
    """
    print(f"Loading weather data from: {input_path}")
    print(f"Format: {file_format}")
    
    try:
        if file_format.lower() == "csv":
            # Load CSV with inferred schema first, then validate
            df = spark.read \
                .option("header", "true") \
                .option("inferSchema", "true") \
                .option("timestampFormat", "yyyy-MM-dd HH:mm:ss") \
                .csv(input_path)
        
        elif file_format.lower() == "parquet":
            df = spark.read.parquet(input_path)
        
        elif file_format.lower() == "json":
            df = spark.read.json(input_path)
        
        else:
            raise ValueError(f"Unsupported file format: {file_format}")
        
        # Show basic info
        row_count = df.count()
        print(f"✓ Successfully loaded {row_count:,} records")
        print(f"Schema:")
        df.printSchema()
        
        return df
    
    except Exception as e:
        print(f"✗ Error loading data: {e}")
        raise


def save_data(df, output_path, file_format="parquet", partition_by=None, mode="overwrite"):
    """
    Save DataFrame to storage.
    
    Args:
        df: DataFrame to save
        output_path: Output path (HDFS, S3, GCS, or local)
        file_format: Output format (parquet, csv, json)
        partition_by: Column(s) to partition by
        mode: Write mode (overwrite, append, error)
    """
    print(f"\nSaving data to: {output_path}")
    print(f"Format: {file_format}")
    
    try:
        writer = df.write.mode(mode)
        
        if partition_by:
            if isinstance(partition_by, str):
                partition_by = [partition_by]
            writer = writer.partitionBy(*partition_by)
            print(f"Partitioning by: {partition_by}")
        
        if file_format.lower() == "parquet":
            writer.option("compression", "snappy").parquet(output_path)
        elif file_format.lower() == "csv":
            writer.option("header", "true").csv(output_path)
        elif file_format.lower() == "json":
            writer.json(output_path)
        else:
            raise ValueError(f"Unsupported output format: {file_format}")
        
        print(f"✓ Data saved successfully")
    
    except Exception as e:
        print(f"✗ Error saving data: {e}")
        raise


def main():
    parser = argparse.ArgumentParser(description='Ingest weather data into Spark')
    parser.add_argument('--input', type=str, required=True,
                       help='Input data path (HDFS, S3, GCS, or local)')
    parser.add_argument('--output', type=str, required=False,
                       help='Output path (optional, for saving processed data)')
    parser.add_argument('--format', type=str, default='csv',
                       choices=['csv', 'parquet', 'json'],
                       help='Input file format')
    parser.add_argument('--output-format', type=str, default='parquet',
                       choices=['parquet', 'csv', 'json'],
                       help='Output file format')
    parser.add_argument('--partition-by', type=str, nargs='+',
                       help='Columns to partition output by')
    
    args = parser.parse_args()
    
    # Create Spark session
    spark = create_spark_session()
    
    try:
        # Load data
        df = load_weather_data(spark, args.input, args.format)
        
        # Show sample data
        print("\nSample data (first 5 rows):")
        df.show(5, truncate=False)
        
        # Save if output path provided
        if args.output:
            save_data(df, args.output, args.output_format, args.partition_by)
        
        # Show summary statistics
        print("\nData Summary:")
        df.describe().show()
        
    except Exception as e:
        print(f"Error in data ingestion: {e}")
        sys.exit(1)
    
    finally:
        spark.stop()


if __name__ == '__main__':
    main()

