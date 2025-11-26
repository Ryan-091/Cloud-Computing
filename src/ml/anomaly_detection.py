"""
Anomaly Detection for Weather Data
Detects anomalies in weather patterns using statistical methods and ML.
"""

import argparse
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, abs as spark_abs, when, count, avg, stddev, lag
)
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans
from pyspark.sql.window import Window


def create_spark_session(app_name="WeatherAnomalyDetection"):
    """Create Spark session."""
    spark = SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.adaptive.enabled", "true") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark


def statistical_anomaly_detection(df, columns=['temperature_c', 'humidity', 'pressure_millibars'], 
                                  threshold=3):
    """
    Detect anomalies using z-score method (statistical outliers).
    Threshold is number of standard deviations from mean.
    """
    print("\n" + "=" * 60)
    print("STATISTICAL ANOMALY DETECTION (Z-Score Method)")
    print("=" * 60)
    
    df_anomalies = df
    
    for col_name in columns:
        if col_name not in df.columns:
            continue
        
        # Calculate mean and stddev
        stats = df.agg(
            avg(col_name).alias("mean"),
            stddev(col_name).alias("stddev")
        ).collect()[0]
        
        mean_val = stats['mean']
        stddev_val = stats['stddev']
        
        if stddev_val is None or stddev_val == 0:
            continue
        
        # Calculate z-score and flag anomalies
        df_anomalies = df_anomalies.withColumn(
            f"{col_name}_zscore",
            spark_abs((col(col_name) - mean_val) / stddev_val)
        ).withColumn(
            f"{col_name}_anomaly",
            when(col(f"{col_name}_zscore") > threshold, True).otherwise(False)
        )
        
        # Count anomalies
        anomaly_count = df_anomalies.filter(col(f"{col_name}_anomaly") == True).count()
        total_count = df_anomalies.count()
        
        print(f"\n{col_name}:")
        print(f"  Mean: {mean_val:.2f}, StdDev: {stddev_val:.2f}")
        print(f"  Anomalies: {anomaly_count:,} ({anomaly_count/total_count*100:.2f}%)")
    
    # Identify records with any anomaly
    anomaly_cols = [f"{c}_anomaly" for c in columns if f"{c}_anomaly" in df_anomalies.columns]
    
    if anomaly_cols:
        condition = col(anomaly_cols[0])
        for col_name in anomaly_cols[1:]:
            condition = condition | col(col_name)
        
        df_anomalies = df_anomalies.withColumn("is_anomaly", condition)
        
        anomaly_count = df_anomalies.filter(col("is_anomaly") == True).count()
        print(f"\nTotal records with at least one anomaly: {anomaly_count:,}")
    
    return df_anomalies


def clustering_anomaly_detection(df, feature_columns=None, k=3, max_iter=20):
    """
    Detect anomalies using K-Means clustering.
    Points far from cluster centers are considered anomalies.
    """
    print("\n" + "=" * 60)
    print("CLUSTERING-BASED ANOMALY DETECTION")
    print("=" * 60)
    
    # Select feature columns
    if feature_columns is None:
        feature_columns = ['temperature_c', 'humidity', 'pressure_millibars', 
                          'wind_speed_kmh']
    
    available_features = [c for c in feature_columns if c in df.columns]
    
    if len(available_features) < 2:
        print("Not enough features for clustering. Skipping...")
        return df
    
    print(f"Using features: {available_features}")
    
    # Prepare features
    assembler = VectorAssembler(inputCols=available_features, outputCol="features")
    df_features = assembler.transform(df.select(available_features + ['date'] if 'date' in df.columns else available_features))
    
    # Scale features
    scaler = StandardScaler(inputCol="features", outputCol="scaled_features",
                           withStd=True, withMean=True)
    scaler_model = scaler.fit(df_features)
    df_scaled = scaler_model.transform(df_features)
    
    # Train K-Means
    print(f"\nTraining K-Means with k={k}...")
    kmeans = KMeans(featuresCol="scaled_features", k=k, maxIter=max_iter, seed=42)
    model = kmeans.fit(df_scaled)
    
    # Get predictions
    predictions = model.transform(df_scaled)
    
    # Calculate distances to cluster centers
    centers = model.clusterCenters()
    
    # Simple anomaly detection: points in small clusters or far from center
    cluster_counts = predictions.groupBy("prediction").count()
    
    print("\nCluster sizes:")
    cluster_counts.show()
    
    # Mark small clusters as anomalies
    total = predictions.count()
    threshold = total * 0.05  # Clusters with < 5% of data
    
    small_clusters = cluster_counts.filter(col("count") < threshold) \
                                   .select("prediction").rdd.flatMap(lambda x: x).collect()
    
    if small_clusters:
        predictions = predictions.withColumn(
            "is_cluster_anomaly",
            col("prediction").isin(small_clusters)
        )
        
        anomaly_count = predictions.filter(col("is_cluster_anomaly") == True).count()
        print(f"\nRecords in small clusters (anomalies): {anomaly_count:,}")
    else:
        predictions = predictions.withColumn("is_cluster_anomaly", when(False, True).otherwise(False))
    
    return predictions


def temperature_swing_detection(df, threshold=15):
    """
    Detect anomalous temperature swings (sudden changes).
    """
    print("\n" + "=" * 60)
    print("TEMPERATURE SWING DETECTION")
    print("=" * 60)
    
    if 'temperature_c' not in df.columns or 'date' not in df.columns:
        print("Required columns not found. Skipping...")
        return df
    
    # Sort by date and calculate temperature change
    window = Window.orderBy("date")
    
    df_with_swing = df.withColumn(
        "temp_prev",
        lag(col("temperature_c"), 1).over(window)
    ).withColumn(
        "temp_swing",
        spark_abs(col("temperature_c") - col("temp_prev"))
    ).withColumn(
        "is_temp_swing_anomaly",
        when(col("temp_swing") > threshold, True).otherwise(False)
    )
    
    anomaly_count = df_with_swing.filter(col("is_temp_swing_anomaly") == True).count()
    print(f"Records with temperature swing > {threshold}°C: {anomaly_count:,}")
    
    return df_with_swing


def main():
    parser = argparse.ArgumentParser(description='Detect anomalies in weather data')
    parser.add_argument('--input', type=str, required=True,
                       help='Input processed data path')
    parser.add_argument('--output', type=str, required=False,
                       help='Output path for anomaly results')
    parser.add_argument('--format', type=str, default='parquet',
                       choices=['parquet', 'csv'],
                       help='Input file format')
    parser.add_argument('--method', type=str, default='all',
                       choices=['statistical', 'clustering', 'swing', 'all'],
                       help='Anomaly detection method')
    parser.add_argument('--threshold', type=float, default=3.0,
                       help='Z-score threshold for statistical method')
    
    args = parser.parse_args()
    
    # Create Spark session
    spark = create_spark_session()
    
    try:
        # Load data
        print(f"Loading data from: {args.input}")
        if args.format == 'parquet':
            df = spark.read.parquet(args.input)
        else:
            df = spark.read.option("header", "true").option("inferSchema", "true").csv(args.input)
        
        print(f"✓ Loaded {df.count():,} records")
        
        results = []
        
        # Run anomaly detection methods
        if args.method in ['statistical', 'all']:
            df_stat = statistical_anomaly_detection(df, threshold=args.threshold)
            results.append(("statistical", df_stat))
        
        if args.method in ['clustering', 'all']:
            df_cluster = clustering_anomaly_detection(df)
            results.append(("clustering", df_cluster))
        
        if args.method in ['swing', 'all']:
            df_swing = temperature_swing_detection(df)
            results.append(("swing", df_swing))
        
        # Save results if output path provided
        if args.output:
            print(f"\nSaving results to: {args.output}")
            for method_name, result_df in results:
                result_df.write.mode("overwrite").option("header", "true").parquet(
                    f"{args.output}/anomalies_{method_name}"
                )
                print(f"✓ Saved {method_name} anomalies")
        
        print("\n" + "=" * 60)
        print("ANOMALY DETECTION COMPLETE")
        print("=" * 60)
        
    except Exception as e:
        print(f"Error in anomaly detection: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
    
    finally:
        spark.stop()


if __name__ == '__main__':
    main()

