"""
Data Preprocessing Module
Cleans and transforms raw weather data for analysis.
"""

import argparse
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, isnan, isnull, trim, lower, to_timestamp,
    year, month, dayofmonth, hour, date_format, round
)
from pyspark.sql.types import DoubleType


def create_spark_session(app_name="WeatherDataPreprocessing"):
    """Create and configure Spark session for preprocessing."""
    spark = SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark


def clean_column_names(df):
    """Clean column names by removing spaces and special characters."""
    for col_name in df.columns:
        new_name = col_name.replace(" ", "_").replace("(", "").replace(")", "").lower()
        df = df.withColumnRenamed(col_name, new_name)
    return df


def handle_missing_values(df):
    """Handle missing values in the dataset."""
    print("Handling missing values...")
    
    # Count missing values before cleaning
    print("\nMissing values before cleaning:")
    for column in df.columns:
        null_count = df.filter(col(column).isNull() | isnan(column)).count()
        if null_count > 0:
            print(f"  {column}: {null_count:,} ({null_count/df.count()*100:.2f}%)")
    
    # Handle missing values based on column type
    cleaned_df = df
    
    # For numeric columns, fill with median or 0
    numeric_columns = [field.name for field in df.schema.fields 
                      if isinstance(field.dataType, (DoubleType,))]
    
    for col_name in numeric_columns:
        # Fill numeric nulls with 0 (or could use median)
        cleaned_df = cleaned_df.fillna({col_name: 0.0})
    
    # For string columns, fill with 'Unknown' or empty string
    string_columns = [field.name for field in df.schema.fields 
                     if field.dataType.simpleString() == 'string']
    
    for col_name in string_columns:
        if 'precip' in col_name.lower():
            cleaned_df = cleaned_df.fillna({col_name: 'none'})
        else:
            cleaned_df = cleaned_df.fillna({col_name: 'Unknown'})
    
    print("✓ Missing values handled")
    return cleaned_df


def convert_timestamp(df):
    """Convert timestamp column to proper datetime format."""
    print("Converting timestamp column...")
    
    # Try to find timestamp/date column
    timestamp_cols = [c for c in df.columns if 'date' in c.lower() or 'time' in c.lower()]
    
    if timestamp_cols:
        timestamp_col = timestamp_cols[0]
        print(f"  Found timestamp column: {timestamp_col}")
        
        df = df.withColumn(
            "timestamp",
            to_timestamp(col(timestamp_col), "yyyy-MM-dd HH:mm:ss")
        )
        
        # Extract date components
        df = df.withColumn("year", year(col("timestamp")))
        df = df.withColumn("month", month(col("timestamp")))
        df = df.withColumn("day", dayofmonth(col("timestamp")))
        df = df.withColumn("hour", hour(col("timestamp")))
        df = df.withColumn("date", date_format(col("timestamp"), "yyyy-MM-dd"))
        
        print("✓ Timestamp converted and date components extracted")
    else:
        print("  No timestamp column found, skipping")
    
    return df


def remove_duplicates(df):
    """Remove duplicate records."""
    print("Removing duplicates...")
    initial_count = df.count()
    df = df.dropDuplicates()
    final_count = df.count()
    removed = initial_count - final_count
    
    if removed > 0:
        print(f"  Removed {removed:,} duplicate records")
    else:
        print("  No duplicates found")
    
    return df


def filter_valid_data(df):
    """Filter out invalid or outlier data."""
    print("Filtering invalid data...")
    initial_count = df.count()
    
    # Filter out invalid temperature values (outside reasonable range)
    if 'temperature_c' in df.columns:
        df = df.filter(
            (col("temperature_c") >= -50) & (col("temperature_c") <= 60)
        )
    
    # Filter out invalid humidity values (should be 0-1 or 0-100)
    if 'humidity' in df.columns:
        df = df.filter(
            (col("humidity") >= 0) & (col("humidity") <= 1)
        )
    
    # Filter out invalid pressure values
    if 'pressure_millibars' in df.columns:
        df = df.filter(
            (col("pressure_millibars") >= 870) & (col("pressure_millibars") <= 1090)
        )
    
    final_count = df.count()
    removed = initial_count - final_count
    
    if removed > 0:
        print(f"  Filtered out {removed:,} invalid records")
    else:
        print("  No invalid records found")
    
    return df


def add_derived_features(df):
    """Add derived features for analysis."""
    print("Adding derived features...")
    
    # Temperature difference (feels like vs actual)
    if 'apparent_temperature_c' in df.columns and 'temperature_c' in df.columns:
        df = df.withColumn(
            "temperature_feel_diff",
            col("apparent_temperature_c") - col("temperature_c")
        )
    
    # Weather condition category (simplified)
    if 'summary' in df.columns:
        df = df.withColumn(
            "weather_category",
            when(col("summary").like("%Clear%"), "Clear")
            .when(col("summary").like("%Cloud%"), "Cloudy")
            .when(col("summary").like("%Rain%"), "Rainy")
            .when(col("summary").like("%Snow%"), "Snowy")
            .when(col("summary").like("%Fog%"), "Foggy")
            .otherwise("Other")
        )
    
    # Wind direction category
    if 'wind_bearing_degrees' in df.columns:
        df = df.withColumn(
            "wind_direction",
            when((col("wind_bearing_degrees") >= 0) & (col("wind_bearing_degrees") < 45), "N")
            .when((col("wind_bearing_degrees") >= 45) & (col("wind_bearing_degrees") < 90), "NE")
            .when((col("wind_bearing_degrees") >= 90) & (col("wind_bearing_degrees") < 135), "E")
            .when((col("wind_bearing_degrees") >= 135) & (col("wind_bearing_degrees") < 180), "SE")
            .when((col("wind_bearing_degrees") >= 180) & (col("wind_bearing_degrees") < 225), "S")
            .when((col("wind_bearing_degrees") >= 225) & (col("wind_bearing_degrees") < 270), "SW")
            .when((col("wind_bearing_degrees") >= 270) & (col("wind_bearing_degrees") < 315), "W")
            .otherwise("NW")
        )
    
    print("✓ Derived features added")
    return df


def round_numeric_columns(df, precision=2):
    """Round numeric columns to specified precision."""
    print(f"Rounding numeric columns to {precision} decimal places...")
    
    numeric_columns = [field.name for field in df.schema.fields 
                      if isinstance(field.dataType, (DoubleType,))]
    
    for col_name in numeric_columns:
        if col_name not in ['year', 'month', 'day', 'hour']:  # Don't round date components
            df = df.withColumn(col_name, round(col(col_name), precision))
    
    return df


def preprocess_data(df):
    """Main preprocessing pipeline."""
    print("=" * 60)
    print("Starting Data Preprocessing Pipeline")
    print("=" * 60)
    
    initial_count = df.count()
    print(f"\nInitial record count: {initial_count:,}")
    
    # Apply preprocessing steps
    df = clean_column_names(df)
    df = handle_missing_values(df)
    df = convert_timestamp(df)
    df = remove_duplicates(df)
    df = filter_valid_data(df)
    df = add_derived_features(df)
    df = round_numeric_columns(df)
    
    final_count = df.count()
    print(f"\nFinal record count: {final_count:,}")
    print(f"Records processed: {final_count:,} ({final_count/initial_count*100:.1f}% retained)")
    print("\n" + "=" * 60)
    print("Preprocessing Complete")
    print("=" * 60)
    
    return df


def main():
    parser = argparse.ArgumentParser(description='Preprocess weather data')
    parser.add_argument('--input', type=str, required=True,
                       help='Input data path (HDFS, S3, GCS, or local)')
    parser.add_argument('--output', type=str, required=True,
                       help='Output path for processed data')
    parser.add_argument('--format', type=str, default='csv',
                       choices=['csv', 'parquet', 'json'],
                       help='Input file format')
    parser.add_argument('--output-format', type=str, default='parquet',
                       choices=['parquet', 'csv'],
                       help='Output file format')
    parser.add_argument('--partition-by', type=str, nargs='+',
                       default=['year', 'month'],
                       help='Columns to partition output by')
    
    args = parser.parse_args()
    
    # Create Spark session
    spark = create_spark_session()
    
    try:
        # Load data
        print(f"Loading data from: {args.input}")
        if args.format == 'csv':
            df = spark.read.option("header", "true").option("inferSchema", "true").csv(args.input)
        elif args.format == 'parquet':
            df = spark.read.parquet(args.input)
        else:
            df = spark.read.json(args.input)
        
        # Preprocess data
        df_processed = preprocess_data(df)
        
        # Show sample of processed data
        print("\nSample of processed data:")
        df_processed.select([
            "date", "temperature_c", "humidity", "pressure_millibars",
            "weather_category", "wind_speed_kmh"
        ]).show(10, truncate=False)
        
        # Save processed data
        print(f"\nSaving processed data to: {args.output}")
        writer = df_processed.write.mode("overwrite")
        
        if args.partition_by:
            # Only partition by columns that exist
            existing_partitions = [p for p in args.partition_by if p in df_processed.columns]
            if existing_partitions:
                writer = writer.partitionBy(*existing_partitions)
        
        if args.output_format == 'parquet':
            writer.option("compression", "snappy").parquet(args.output)
        else:
            writer.option("header", "true").csv(args.output)
        
        print("✓ Preprocessing complete and data saved")
        
        # Show summary statistics
        print("\nSummary statistics:")
        df_processed.describe([
            "temperature_c", "humidity", "pressure_millibars",
            "wind_speed_kmh", "visibility_km"
        ]).show()
        
    except Exception as e:
        print(f"Error in preprocessing: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
    
    finally:
        spark.stop()


if __name__ == '__main__':
    main()

