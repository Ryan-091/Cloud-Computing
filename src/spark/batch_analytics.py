"""
Spark Batch Analytics
Performs comprehensive analytics on weather data using Spark DataFrames.
"""

import argparse
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, avg, min as spark_min, max as spark_max, count, stddev,
    sum as spark_sum, when, year, month, desc, asc
)
from pyspark.sql.window import Window


def create_spark_session(app_name="WeatherBatchAnalytics"):
    """Create Spark session with optimizations."""
    spark = SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.shuffle.partitions", "200") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark


def load_data(spark, input_path, format_type="parquet"):
    """Load weather data."""
    print(f"Loading data from: {input_path}")
    
    if format_type == "parquet":
        df = spark.read.parquet(input_path)
    elif format_type == "csv":
        df = spark.read.option("header", "true").option("inferSchema", "true").csv(input_path)
    else:
        raise ValueError(f"Unsupported format: {format_type}")
    
    print(f"✓ Loaded {df.count():,} records")
    return df


def basic_statistics(df):
    """Calculate basic statistical summaries."""
    print("\n" + "=" * 60)
    print("BASIC STATISTICS")
    print("=" * 60)
    
    # Temperature statistics
    if 'temperature_c' in df.columns:
        temp_stats = df.agg(
            spark_min("temperature_c").alias("min_temp"),
            spark_max("temperature_c").alias("max_temp"),
            avg("temperature_c").alias("mean_temp"),
            stddev("temperature_c").alias("stddev_temp"),
            count("temperature_c").alias("count")
        )
        
        print("\nTemperature Statistics:")
        temp_stats.show(truncate=False)
    
    # Humidity statistics
    if 'humidity' in df.columns:
        hum_stats = df.agg(
            spark_min("humidity").alias("min_humidity"),
            spark_max("humidity").alias("max_humidity"),
            avg("humidity").alias("mean_humidity"),
            stddev("humidity").alias("stddev_humidity")
        )
        
        print("\nHumidity Statistics:")
        hum_stats.show(truncate=False)
    
    # Pressure statistics
    if 'pressure_millibars' in df.columns:
        press_stats = df.agg(
            spark_min("pressure_millibars").alias("min_pressure"),
            spark_max("pressure_millibars").alias("max_pressure"),
            avg("pressure_millibars").alias("mean_pressure"),
            stddev("pressure_millibars").alias("stddev_pressure")
        )
        
        print("\nPressure Statistics:")
        press_stats.show(truncate=False)
    
    # Wind speed statistics
    if 'wind_speed_kmh' in df.columns:
        wind_stats = df.agg(
            spark_min("wind_speed_kmh").alias("min_wind_speed"),
            spark_max("wind_speed_kmh").alias("max_wind_speed"),
            avg("wind_speed_kmh").alias("mean_wind_speed"),
            stddev("wind_speed_kmh").alias("stddev_wind_speed")
        )
        
        print("\nWind Speed Statistics:")
        wind_stats.show(truncate=False)


def temporal_analysis(df):
    """Analyze weather patterns over time."""
    print("\n" + "=" * 60)
    print("TEMPORAL ANALYSIS")
    print("=" * 60)
    
    # Check if date columns exist
    has_year = 'year' in df.columns
    has_month = 'month' in df.columns
    has_date = 'date' in df.columns
    
    if has_year and has_month:
        # Monthly averages
        monthly_avg = df.groupBy("year", "month").agg(
            avg("temperature_c").alias("avg_temp"),
            avg("humidity").alias("avg_humidity"),
            avg("pressure_millibars").alias("avg_pressure"),
            count("*").alias("record_count")
        ).orderBy("year", "month")
        
        print("\nMonthly Averages:")
        monthly_avg.show(20, truncate=False)
    
    if has_year:
        # Yearly averages
        yearly_avg = df.groupBy("year").agg(
            avg("temperature_c").alias("avg_temp"),
            avg("humidity").alias("avg_humidity"),
            avg("pressure_millibars").alias("avg_pressure"),
            count("*").alias("record_count")
        ).orderBy("year")
        
        print("\nYearly Averages:")
        yearly_avg.show(truncate=False)


def weather_condition_analysis(df):
    """Analyze weather conditions."""
    print("\n" + "=" * 60)
    print("WEATHER CONDITION ANALYSIS")
    print("=" * 60)
    
    if 'weather_category' in df.columns:
        condition_stats = df.groupBy("weather_category").agg(
            count("*").alias("count"),
            avg("temperature_c").alias("avg_temp"),
            avg("humidity").alias("avg_humidity"),
            avg("wind_speed_kmh").alias("avg_wind_speed")
        ).orderBy(desc("count"))
        
        print("\nWeather Condition Statistics:")
        condition_stats.show(truncate=False)
    
    if 'summary' in df.columns:
        summary_counts = df.groupBy("summary").count().orderBy(desc("count"))
        print("\nWeather Summary Counts (Top 10):")
        summary_counts.show(10, truncate=False)


def correlation_analysis(df):
    """Analyze correlations between weather variables."""
    print("\n" + "=" * 60)
    print("CORRELATION ANALYSIS")
    print("=" * 60)
    
    # Select numeric columns
    numeric_cols = ['temperature_c', 'humidity', 'pressure_millibars', 
                   'wind_speed_kmh', 'visibility_km']
    available_cols = [c for c in numeric_cols if c in df.columns]
    
    if len(available_cols) >= 2:
        # Calculate correlation matrix
        print("\nCorrelation Matrix:")
        for i, col1 in enumerate(available_cols):
            for col2 in available_cols[i+1:]:
                corr = df.stat.corr(col1, col2)
                print(f"{col1} vs {col2}: {corr:.4f}")


def extreme_weather_events(df):
    """Identify extreme weather events."""
    print("\n" + "=" * 60)
    print("EXTREME WEATHER EVENTS")
    print("=" * 60)
    
    if 'temperature_c' in df.columns:
        # Hottest days
        print("\nTop 10 Hottest Days:")
        hottest = df.select("date", "temperature_c", "humidity", "summary") \
                    .orderBy(desc("temperature_c")) \
                    .limit(10)
        hottest.show(truncate=False)
        
        # Coldest days
        print("\nTop 10 Coldest Days:")
        coldest = df.select("date", "temperature_c", "humidity", "summary") \
                    .orderBy(asc("temperature_c")) \
                    .limit(10)
        coldest.show(truncate=False)
    
    if 'wind_speed_kmh' in df.columns:
        # Windiest days
        print("\nTop 10 Windiest Days:")
        windiest = df.select("date", "wind_speed_kmh", "temperature_c", "summary") \
                     .orderBy(desc("wind_speed_kmh")) \
                     .limit(10)
        windiest.show(truncate=False)


def save_results(df, results, output_path, mongodb_connection=None):
    """Save analysis results to output path and optionally MongoDB."""
    print(f"\nSaving results to: {output_path}")
    
    # Combine all results into summary
    # For now, save key statistics
    if 'temperature_c' in df.columns:
        summary = df.agg(
            spark_min("temperature_c").alias("min_temp"),
            spark_max("temperature_c").alias("max_temp"),
            avg("temperature_c").alias("mean_temp"),
            count("*").alias("total_records")
        )
        summary.write.mode("overwrite").option("header", "true").csv(f"{output_path}/summary")
        
        # Export to MongoDB if connection string provided
        if mongodb_connection:
            try:
                from src.database.mongodb_client import MongoDBClient
                mongodb = MongoDBClient(mongodb_connection, "weather_analytics")
                
                # Get summary as dict
                summary_dict = summary.collect()[0].asDict()
                mongodb.upsert_statistics(
                    'weather_statistics',
                    'temperature_summary',
                    {
                        'min_temp': float(summary_dict['min_temp']),
                        'max_temp': float(summary_dict['max_temp']),
                        'mean_temp': float(summary_dict['mean_temp']),
                        'total_records': int(summary_dict['total_records'])
                    }
                )
                mongodb.close()
                print("✓ Results also saved to MongoDB")
            except Exception as e:
                print(f"Warning: Could not save to MongoDB: {e}")
    
    print("✓ Results saved")


def main():
    parser = argparse.ArgumentParser(description='Run batch analytics on weather data')
    parser.add_argument('--input', type=str, required=True,
                       help='Input data path')
    parser.add_argument('--output', type=str, required=False,
                       help='Output path for results')
    parser.add_argument('--format', type=str, default='parquet',
                       choices=['parquet', 'csv'],
                       help='Input file format')
    parser.add_argument('--cache', action='store_true',
                       help='Cache DataFrame in memory for faster processing')
    parser.add_argument('--mongodb', type=str, default=None,
                       help='MongoDB connection string (optional)')
    
    args = parser.parse_args()
    
    # Create Spark session
    spark = create_spark_session()
    
    try:
        # Load data
        df = load_data(spark, args.input, args.format)
        
        # Cache if requested
        if args.cache:
            df.cache()
            print("✓ DataFrame cached in memory")
        
        # Run analytics
        basic_statistics(df)
        temporal_analysis(df)
        weather_condition_analysis(df)
        correlation_analysis(df)
        extreme_weather_events(df)
        
        # Save results if output path provided
        if args.output:
            save_results(df, None, args.output, args.mongodb)
        
        print("\n" + "=" * 60)
        print("ANALYTICS COMPLETE")
        print("=" * 60)
        
    except Exception as e:
        print(f"Error in batch analytics: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
    
    finally:
        spark.stop()


if __name__ == '__main__':
    main()

