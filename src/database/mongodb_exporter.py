"""
MongoDB Exporter Module
Exports Spark DataFrames and analytics results to MongoDB.
"""

import argparse
import sys
from pyspark.sql import SparkSession
from src.database.mongodb_client import MongoDBClient


def export_dataframe_to_mongodb(df, collection_name, connection_string=None, 
                                database_name="weather_analytics", batch_size=1000):
    """
    Export Spark DataFrame to MongoDB.
    
    Args:
        df: Spark DataFrame
        collection_name: MongoDB collection name
        connection_string: MongoDB connection string
        database_name: Database name
        batch_size: Batch size for inserts
    """
    mongodb = MongoDBClient(connection_string, database_name)
    
    try:
        count = mongodb.insert_dataframe_results(
            collection_name, df, batch_size
        )
        print(f"✓ Exported {count} records to MongoDB collection: {collection_name}")
        return count
    finally:
        mongodb.close()


def export_analytics_summary(spark, input_path, connection_string=None, 
                             database_name="weather_analytics"):
    """
    Export analytics summary to MongoDB.
    
    Args:
        spark: SparkSession
        input_path: Path to processed data
        connection_string: MongoDB connection string
        database_name: Database name
    """
    from pyspark.sql.functions import avg, min as spark_min, max as spark_max, count
    
    print("Loading data for analytics summary...")
    df = spark.read.parquet(input_path)
    
    mongodb = MongoDBClient(connection_string, database_name)
    
    try:
        # Calculate summary statistics
        if 'temperature_c' in df.columns:
            temp_stats = df.agg(
                spark_min("temperature_c").alias("min_temp"),
                spark_max("temperature_c").alias("max_temp"),
                avg("temperature_c").alias("mean_temp"),
                count("temperature_c").alias("count")
            ).collect()[0]
            
            mongodb.upsert_statistics(
                'weather_statistics',
                'temperature',
                {
                    'min': float(temp_stats['min_temp']),
                    'max': float(temp_stats['max_temp']),
                    'mean': float(temp_stats['mean_temp']),
                    'count': int(temp_stats['count'])
                }
            )
        
        if 'humidity' in df.columns:
            hum_stats = df.agg(
                spark_min("humidity").alias("min_humidity"),
                spark_max("humidity").alias("max_humidity"),
                avg("humidity").alias("mean_humidity"),
                count("humidity").alias("count")
            ).collect()[0]
            
            mongodb.upsert_statistics(
                'weather_statistics',
                'humidity',
                {
                    'min': float(hum_stats['min_humidity']),
                    'max': float(hum_stats['max_humidity']),
                    'mean': float(hum_stats['mean_humidity']),
                    'count': int(hum_stats['count'])
                }
            )
        
        print("✓ Analytics summary exported to MongoDB")
        
    finally:
        mongodb.close()


def main():
    parser = argparse.ArgumentParser(description='Export data to MongoDB')
    parser.add_argument('--input', type=str, required=True,
                       help='Input data path (parquet or CSV)')
    parser.add_argument('--collection', type=str, required=True,
                       help='MongoDB collection name')
    parser.add_argument('--format', type=str, default='parquet',
                       choices=['parquet', 'csv'],
                       help='Input file format')
    parser.add_argument('--connection-string', type=str, default=None,
                       help='MongoDB connection string (or use env var)')
    parser.add_argument('--database', type=str, default='weather_analytics',
                       help='MongoDB database name')
    parser.add_argument('--batch-size', type=int, default=1000,
                       help='Batch size for MongoDB inserts')
    parser.add_argument('--mode', type=str, default='full',
                       choices=['full', 'summary'],
                       help='Export mode: full data or summary statistics')
    
    args = parser.parse_args()
    
    # Create Spark session
    spark = SparkSession.builder \
        .appName("MongoDBExporter") \
        .config("spark.sql.adaptive.enabled", "true") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    try:
        # Load data
        print(f"Loading data from: {args.input}")
        if args.format == 'parquet':
            df = spark.read.parquet(args.input)
        else:
            df = spark.read.option("header", "true").option("inferSchema", "true").csv(args.input)
        
        print(f"Loaded {df.count():,} records")
        
        if args.mode == 'full':
            # Export full dataset
            export_dataframe_to_mongodb(
                df, args.collection, args.connection_string,
                args.database, args.batch_size
            )
        else:
            # Export summary only
            export_analytics_summary(
                spark, args.input, args.connection_string, args.database
            )
        
        print("\n✓ Export to MongoDB complete")
        
    except Exception as e:
        print(f"Error exporting to MongoDB: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
    
    finally:
        spark.stop()


if __name__ == '__main__':
    main()

